# Build & Distribution Guide

## Prerequisites

Install build tools:
```bash
pip install build twine
```

## Building the Wheel

### 1. Clean Previous Builds
```bash
rm -rf dist/ build/ src/*.egg-info
```

### 2. Build the Wheel
```bash
python -m build
```

This creates:
- `dist/magedata_sdk-0.1.0-py3-none-any.whl` (wheel file)
- `dist/magedata-sdk-0.1.0.tar.gz` (source distribution)

### 3. Verify the Build
```bash
# Check wheel contents
unzip -l dist/magedata_sdk-0.1.0-py3-none-any.whl

# Should show:
# - databricks_wrapper/__init__.py
# - databricks_wrapper/magedata_client.py
# - databricks_wrapper/spark_udfs.py
# - databricks_wrapper/databricks_example.py
```

## Testing the Wheel Locally

### Install in a Clean Virtual Environment
```bash
# Create test environment
python -m venv test_env
source test_env/bin/activate  # On Windows: test_env\Scripts\activate

# Install the wheel
pip install dist/magedata_sdk-0.1.0-py3-none-any.whl

# Test import
python -c "from databricks_wrapper import MageDataClient; print('Success!')"

# Test with dependencies
pip install pandas tqdm
python -c "from databricks_wrapper import MageDataClient; c = MageDataClient('http://test.com', 'key'); print('Client created!')"

# Cleanup
deactivate
rm -rf test_env
```

## Distribution to Clients

### Option 1: Direct File Sharing
Share the wheel file directly:
```
dist/magedata_sdk-0.1.0-py3-none-any.whl
```

**Client Installation**:
```bash
pip install magedata_sdk-0.1.0-py3-none-any.whl
```

### Option 2: Databricks DBFS Upload
```python
# In Databricks notebook:
dbutils.fs.cp("file:/path/to/magedata_sdk-0.1.0-py3-none-any.whl",
              "dbfs:/FileStore/wheels/magedata_sdk-0.1.0-py3-none-any.whl")

# Install on cluster
%pip install /dbfs/FileStore/wheels/magedata_sdk-0.1.0-py3-none-any.whl
```

### Option 3: Databricks Cluster Library
1. Go to Cluster → Libraries → Install New
2. Select "Upload" → "Python Whl"
3. Upload `magedata_sdk-0.1.0-py3-none-any.whl`
4. Click Install

### Option 4: Private PyPI Server (Optional)
If you have a private PyPI repository:
```bash
twine upload --repository-url https://your-pypi.com/simple dist/magedata_sdk-0.1.0-py3-none-any.whl
```

## Client Usage Examples

### Basic Pandas Usage
```python
from databricks_wrapper import MageDataClient
import pandas as pd

# Set environment variables (recommended)
import os
os.environ['MAGEDATA_BASE_URL'] = 'https://api.magedata.com'
os.environ['MAGEDATA_API_KEY'] = 'your-api-key'

# Initialize client
client = MageDataClient()

# Load and anonymize
df = pd.read_csv('data.csv')
masked_df = client.anonymize_dataframe(
    df,
    column_mappings={'ssn': 'SSN', 'email': 'Email Address'}
)

print(client.get_stats())
client.close()
```

### Databricks Spark Usage
```python
from databricks_wrapper import MageDataClient

# Initialize with Databricks secrets
with MageDataClient(
    base_url="https://api.magedata.com",
    api_key=dbutils.secrets.get("magedata", "api_key"),
    max_workers=10
) as client:

    # Read from Delta
    df = spark.table("catalog.schema.customers")

    # Anonymize
    masked_df = client.anonymize_spark_dataframe(
        df,
        column_mappings={
            'ssn': 'SSN',
            'email': 'Email Address',
            'phone': 'Phone Number'
        }
    )

    # Write back
    masked_df.write.mode("overwrite").saveAsTable("catalog.schema.customers_masked")

    print(client.get_stats())
```

## Version Management

### Updating Version Number

Edit `pyproject.toml`:
```toml
[project]
version = "0.1.1"  # Increment version
```

Edit `src/databricks_wrapper/__init__.py`:
```python
__version__ = "0.1.1"  # Keep in sync
```

### Semantic Versioning
- **0.1.x** - Patch releases (bug fixes)
- **0.x.0** - Minor releases (new features, backward compatible)
- **x.0.0** - Major releases (breaking changes)

## Troubleshooting

### Build Fails
```bash
# Install/upgrade build tools
pip install --upgrade build setuptools wheel
```

### Import Errors After Install
```bash
# Check installation
pip show magedata-sdk

# Verify package structure
python -c "import databricks_wrapper; print(databricks_wrapper.__file__)"
```

### Missing Dependencies
```bash
# Install with development dependencies
pip install "magedata_sdk[dev]"

# Or install dependencies separately
pip install -r <(python -c "import tomllib; print('\n'.join(tomllib.load(open('pyproject.toml', 'rb'))['project']['dependencies']))")
```

## Quality Checks Before Distribution

### 1. Syntax Check
```bash
python -m py_compile src/databricks_wrapper/*.py
```

### 2. Run Tests
```bash
pytest tests/ -v
```

### 3. Type Check
```bash
mypy src/databricks_wrapper/
```

### 4. Lint Check
```bash
flake8 src/databricks_wrapper/
```

### 5. Format Check
```bash
black --check src/databricks_wrapper/
```

### 6. Coverage Check
```bash
pytest tests/ --cov=databricks_wrapper --cov-report=term-missing
```

## Distribution Checklist

- [ ] Version number updated in `pyproject.toml` and `__init__.py`
- [ ] All tests passing
- [ ] Code formatted with Black
- [ ] Type hints verified with mypy
- [ ] README.md updated with changes
- [ ] IMPROVEMENTS.md documented (if major changes)
- [ ] Clean build: `rm -rf dist/ build/`
- [ ] Build wheel: `python -m build`
- [ ] Test wheel in clean environment
- [ ] Verify imports work
- [ ] Create release notes
- [ ] Tag git commit (if using version control)
- [ ] Distribute wheel to clients

## Support Information

Provide clients with:
1. Wheel file: `magedata_sdk-0.1.0-py3-none-any.whl`
2. README.md (usage documentation)
3. Example notebooks/scripts
4. Support contact: MageData Support

## Notes

- The wheel is platform-independent (`-py3-none-any`)
- Compatible with Python 3.8+
- PySpark is an optional dependency (only needed for Spark usage)
- Total package size: ~50KB (without dependencies)
