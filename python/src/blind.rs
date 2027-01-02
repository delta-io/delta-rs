use std::collections::HashMap;
use std::sync::Mutex;

use deltalake::kernel::Add;
use deltalake::{BlindCommitOptions, BlindDeltaTable, DeltaTableError};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::error::{CommitFailedError, PythonError, to_rt_err};
use crate::schema::schema_to_pyobject;
use crate::utils::rt;
use crate::{PyAddAction, PyTransaction};

/// Python handle for metadata access and appending prewritten files.
#[pyclass(module = "deltalake._internal", frozen)]
pub(crate) struct RawBlindDeltaTable {
    table: Mutex<BlindDeltaTable>,
}

#[pymethods]
impl RawBlindDeltaTable {
    #[new]
    #[pyo3(signature = (table_uri, storage_options=None))]
    fn new(
        py: Python<'_>,
        table_uri: String,
        storage_options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let table = py
            .detach(|| {
                rt().block_on(BlindDeltaTable::try_new_with_options(
                    table_uri,
                    storage_options.unwrap_or_default(),
                ))
            })
            .map_err(PythonError::from)?;
        Ok(Self {
            table: Mutex::new(table),
        })
    }

    fn version(&self, py: Python<'_>) -> PyResult<u64> {
        py.detach(|| Ok(self.table.lock().map_err(to_rt_err)?.version()))
    }

    fn schema<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let schema =
            py.detach(|| -> PyResult<_> { Ok(self.table.lock().map_err(to_rt_err)?.schema()) })?;
        schema_to_pyobject(schema, py)
    }

    fn transaction_version(&self, py: Python<'_>, app_id: String) -> PyResult<Option<i64>> {
        py.detach(|| {
            let table = self.table.lock().map_err(to_rt_err)?;
            rt().block_on(table.transaction_version(app_id))
                .map_err(|err| PythonError::from(err).into())
        })
    }

    #[pyo3(signature = (add_actions, *, app_transactions=None))]
    fn commit(
        &self,
        py: Python<'_>,
        add_actions: Vec<PyAddAction>,
        app_transactions: Option<Vec<PyTransaction>>,
    ) -> PyResult<u64> {
        py.detach(|| {
            if add_actions.iter().any(|add| !add.data_change) {
                return Err(PyValueError::new_err(
                    "BlindDeltaTable only supports AddAction entries with data_change=True",
                ));
            }
            let mut options = BlindCommitOptions::default();
            for transaction in app_transactions.unwrap_or_default() {
                if transaction.last_updated.is_some() {
                    return Err(PyValueError::new_err(
                        "BlindDeltaTable requires Transaction.last_updated=None; the kernel sets the commit timestamp",
                    ));
                }
                options = options.with_transaction_id(transaction.app_id, transaction.version);
            }
            let adds = add_actions.iter().map(Add::from).collect();
            let mut table = self.table.lock().map_err(to_rt_err)?;
            rt().block_on(table.commit_with(adds, options))
                .map_err(|error| match error {
                    error @ DeltaTableError::VersionAlreadyExists(_) => {
                        CommitFailedError::new_err(error.to_string())
                    }
                    error => PythonError::from(error).into(),
                })
        })
    }
}
