from airflow.plugins_manager import AirflowPlugin
from flask import Blueprint, Response
from airflow.models import DagModel, DagRun, TaskInstance
from airflow.utils.session import provide_session
from sqlalchemy import func
from datetime import datetime

bp = Blueprint("simple_dashboard", __name__, url_prefix="/simple-dashboard")

@bp.route("/")
@provide_session
def dashboard(session=None):
    dag_list = session.query(DagModel.dag_id, DagModel.is_paused).all()
    
    rows = ""
    for dag_id, is_paused in dag_list:
        run_count = session.query(func.count(DagRun.id)).filter(DagRun.dag_id == dag_id).scalar() or 0
        last_run = session.query(func.max(DagRun.execution_date)).filter(DagRun.dag_id == dag_id).scalar()
        success = session.query(func.count(TaskInstance.task_id)).filter(
            TaskInstance.dag_id == dag_id, TaskInstance.state == 'success').scalar() or 0
        failed = session.query(func.count(TaskInstance.task_id)).filter(
            TaskInstance.dag_id == dag_id, TaskInstance.state == 'failed').scalar() or 0
        
        rows += f"""<tr>
            <td>{dag_id}</td>
            <td>{'Yes' if is_paused else 'No'}</td>
            <td>{run_count}</td>
            <td>{last_run.strftime('%Y-%m-%d %H:%M') if last_run else '-'}</td>
            <td style="color:green;font-weight:bold">{success}</td>
            <td style="color:red;font-weight:bold">{failed}</td>
        </tr>"""
    
    html = f"""<!DOCTYPE html>
<html><head><title>DAG Dashboard</title>
<style>
body{{font-family:Arial;margin:20px;background:#f5f5f5}}
.container{{max-width:1200px;margin:0 auto;background:white;padding:20px;border-radius:8px}}
table{{width:100%;border-collapse:collapse;margin-top:20px}}
th,td{{padding:12px;border:1px solid #ddd;text-align:left}}
th{{background:#017cee;color:white}}
tr:hover{{background:#f9f9f9}}
input{{padding:8px;width:300px;margin-bottom:10px;border:1px solid #ddd;border-radius:4px}}
button{{padding:8px 16px;background:#017cee;color:white;border:none;border-radius:4px;cursor:pointer}}
</style></head><body>
<div class="container">
<h2>📊 Airflow DAG Dashboard</h2>
<input id="search" placeholder="Search DAG..." onkeyup="filter()">
<button onclick="location.reload()">Refresh</button>
<p style="color:#666;font-size:0.9em">Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
<table id="table"><thead><tr>
<th>DAG ID</th><th>Paused</th><th>Runs</th><th>Last Run</th><th>Success</th><th>Failed</th>
</tr></thead><tbody>{rows}</tbody></table>
</div>
<script>
function filter(){{
const v=document.getElementById('search').value.toLowerCase();
const rows=document.getElementById('table').getElementsByTagName('tr');
for(let i=1;i<rows.length;i++){{
const td=rows[i].getElementsByTagName('td')[0];
rows[i].style.display=td&&td.textContent.toLowerCase().includes(v)?'':'none';
}}
}}
</script></body></html>"""
    
    return Response(html, mimetype='text/html')

class SimpleDashboardPlugin(AirflowPlugin):
    name = "simple_dashboard"
    flask_blueprints = [bp]
