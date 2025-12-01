# Code Issues Fixed - Airflow Dashboard

## Issues Identified and Resolved

### 1. **Deprecated Import in BashOperator DAG** ⚠️
**File:** `dags/dag_using_BashOperator.py`

**Problem:**
- Using deprecated import: `from airflow.operators.bash import BashOperator`
- This causes deprecation warnings in logs

**Fix Applied:**
```python
# Changed from:
from airflow.operators.bash import BashOperator

# To:
from airflow.providers.standard.operators.bash import BashOperator
```

---

### 2. **Missing start_date in PythonOperator DAG** ❌
**File:** `dags/dag_using_PythonOperator.py`

**Problem:**
- DAG definition missing required `start_date` parameter
- This prevents the DAG from being scheduled properly

**Fix Applied:**
```python
with DAG(
    default_args = default_args,
    dag_id='dag_using_python_operator_v3',
    description='our first dag using python operator',
    start_date=datetime(2025, 10, 1),  # ADDED THIS LINE
    schedule='@daily'
) as dag:
```

---

### 3. **Plugin Implementation Incompatibility** 🔧
**File:** `plugins/dag_dashboard/__init__.py`

**Problem:**
- Using FastAPI router approach which doesn't work properly with Airflow 3.x plugin system
- The `on_load` method with `app.include_router` is not the correct approach for Airflow plugins
- API endpoint path mismatch

**Fix Applied:**
- Converted from FastAPI to Flask Blueprint (Airflow's standard plugin approach)
- Changed from:
  - FastAPI `APIRouter` with `on_load` method
  - `JSONResponse` and `HTMLResponse`
- To:
  - Flask `Blueprint` with proper registration
  - Flask's `jsonify` for JSON responses
  - Proper `flask_blueprints` attribute in plugin class

**Key Changes:**
```python
# OLD (FastAPI approach - doesn't work):
from airflow.api_fastapi.app import app
from fastapi import APIRouter
router = APIRouter()
class DagDashboardPlugin(AirflowPlugin):
    def on_load(self, *args, **kwargs):
        app.include_router(router, prefix="/plugin/dag_dashboard")

# NEW (Flask Blueprint - correct approach):
from flask import Blueprint, jsonify
bp = Blueprint("dag_dashboard", __name__, url_prefix="/dag_dashboard")
class DagDashboardPlugin(AirflowPlugin):
    flask_blueprints = [bp]
```

---

### 4. **Incorrect API Endpoint in Dashboard HTML** 🌐
**File:** `plugins/dag_dashboard/templates/dashboard.html`

**Problem:**
- Fetch URL was `/plugin/dag_dashboard/summary`
- This doesn't match the actual registered route

**Fix Applied:**
```javascript
// Changed from:
const res = await fetch("/plugin/dag_dashboard/summary");

// To:
const res = await fetch("/dag_dashboard/summary");
```

---

## How to Test the Fixes

1. **Restart Airflow services:**
   ```bash
   docker-compose down
   docker-compose up -d
   ```

2. **Access the dashboard:**
   - Navigate to: `http://localhost:8080/dag_dashboard/dashboard`

3. **Verify DAGs are loading:**
   - Check Airflow UI at `http://localhost:8080`
   - Both DAGs should appear without errors
   - No deprecation warnings in logs

4. **Test the dashboard:**
   - Click "Refresh" button
   - Search functionality should work
   - DAG statistics should display correctly

---

## Summary

All critical issues have been fixed:
✅ Deprecated imports replaced with standard providers
✅ Missing start_date added to DAG
✅ Plugin properly implemented using Flask Blueprint
✅ API endpoints correctly configured
✅ Dashboard HTML updated with correct paths

The code should now run properly without errors!
