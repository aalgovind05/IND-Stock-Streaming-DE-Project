# Local Python tests

Use the working project-local environment from PowerShell at the repository root:

```powershell
# Install or reproduce test dependencies:
& ./.venv-local/Scripts/python.exe -m pip install -r requirements-test.txt

# Run all current synthetic tests:
& ./.venv-local/Scripts/python.exe -m pytest -q

# Run one test module with more detail:
& ./.venv-local/Scripts/python.exe -m pytest tests/test_producer_contract.py -v
```

If rebuilding the test environment, create a virtual environment with an installed
Python 3.10 or newer, then use that environment's Python for both installation
and testing. The current `.venv-local` uses Python 3.13.9; `.venv` references a
missing interpreter. In the editor, select `.venv-local/Scripts/python.exe` as
the Python interpreter. Activation is optional when using the explicit commands.

Pytest discovers `test_*.py` files and `test_*` functions. Import pytest only in
test modules when needed for features such as parametrization and fixtures.
Do not add it to the live producer or import the live producer to test it.
Current tests extract functions without executing credential-loading module code.

The five current cases cover selected event fields, missing tokens, unknown
symbols, routing keys, successful retries, and exhausted-send accounting. They
do not certify full producer reliability, broker/Azure integrations, or Databricks.
The test dependency is kept separate from production container requirements.

Verified locally on 2026-12-17: Python 3.13.9, pytest 9.2.0; all five cases
passed in 0.13 seconds. `pip check` reported no broken requirements in this test
environment. Live producer dependencies and cloud integrations were not tested.

## Next milestone: Databricks bronze

User reports that Event Hubs is receiving events and `capture` contains Avro
files (2026-12-17). This has not been independently checked here.

1. Confirm the existing Databricks workspace/runtime, storage account, exact capture
   prefix, and authorized storage access. Use non-secret identifiers; never paste keys.
2. Inspect an existing file's schema inside the authorized environment. Capture
   Avro has a transport envelope including nullable binary `Body`; validate the
   actual schema before implementing the reader.
3. Prepare an Auto Loader Avro reader and Delta bronze writer with durable schema
   and checkpoint locations. Keep source, output, and state paths distinct.
4. Preserve original body bytes and available transport/file metadata in bronze.
   Parse and validate producer JSON for silver, keeping raw bronze intact.
5. Validate initial load and restart behavior before gold calculations. Track
   counts and duplicates; file checkpointing alone does not remove producer duplicates.

Do not create resources or start cloud compute as part of the local test setup.
PySpark/Databricks dependencies will be chosen against the actual runtime when
that stage is implemented, rather than assumed compatible with local Python.

References:
- https://pypi.org/project/pytest/9.2.0/
- https://learn.microsoft.com/en-us/azure/event-hubs/explore-captured-avro-files
- https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/
