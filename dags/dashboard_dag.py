from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.models import DagModel, DagRun, TaskInstance
from airflow.utils.session import provide_session
from sqlalchemy import func
from datetime import datetime
import json
import os

@provide_session
def generate_dashboard(session=None):
    """Generate dashboard HTML with embedded data"""
    dag_list = session.query(DagModel.dag_id, DagModel.is_paused).all()
    
    output = []
    for dag_id, is_paused in dag_list:
        run_count = session.query(func.count(DagRun.id)).filter(DagRun.dag_id == dag_id).scalar() or 0
        last_run = session.query(func.max(DagRun.execution_date)).filter(DagRun.dag_id == dag_id).scalar()
        success_count = session.query(func.count(TaskInstance.task_id)).filter(
            TaskInstance.dag_id == dag_id, TaskInstance.state == 'success').scalar() or 0
        failed_count = session.query(func.count(TaskInstance.task_id)).filter(
            TaskInstance.dag_id == dag_id, TaskInstance.state == 'failed').scalar() or 0
        
        output.append({
            "dag_id": dag_id,
            "is_paused": bool(is_paused),
            "run_count": int(run_count),
            "last_run_at": last_run.isoformat() if last_run else None,
            "success_count": int(success_count),
            "failed_count": int(failed_count)
        })
    
    html = f"""<!DOCTYPE html>
<html>
<head>
    <title>Airflow DAG Dashboard</title>
    <style>
        body {{ font-family: Arial; margin: 20px; background: #f5f5f5; }}
        .container {{ max-width: 1200px; margin: 0 auto; background: white; padding: 20px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }}
        h2 {{ color: #333; }}
        table {{ width: 100%; border-collapse: collapse; margin-top: 20px; }}
        th, td {{ padding: 12px; border: 1px solid #ddd; text-align: left; }}
        th {{ background: #017cee; color: white; }}
        tr:hover {{ background: #f9f9f9; }}
        .ok {{ color: green; font-weight: bold; }}
        .err {{ color: red; font-weight: bold; }}
        #search {{ margin-bottom: 10px; padding: 8px; width: 300px; border: 1px solid #ddd; border-radius: 4px; }}
        button {{ padding: 8px 16px; background: #017cee; color: white; border: none; border-radius: 4px; cursor: pointer; }}
        button:hover {{ background: #0056b3; }}
        .timestamp {{ color: #666; font-size: 0.9em; margin-top: 10px; }}
    </style>
</head>
<body>
<div class="container">
    <h2>📊 Airflow DAG Dashboard</h2>
    <input id="search" placeholder="Search DAG..." onkeyup="filterTable()" />
    <button onclick="location.reload()">Refresh</button>
    <div class="timestamp">Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</div>
    
    <table id="dagTable">
        <thead>
            <tr>
                <th>DAG ID</th>
                <th>Paused</th>
                <th>Runs</th>
                <th>Last Run</th>
                <th>Success</th>
                <th>Failed</th>
            </tr>
        </thead>
        <tbody id="tbody">
"""
    
    for dag in output:
        html += f"""
            <tr>
                <td>{dag['dag_id']}</td>
                <td>{' Yes' if dag['is_paused'] else 'No'}</td>
                <td>{dag['run_count']}</td>
                <td>{dag['last_run_at'] or '-'}</td>
                <td class="ok">{dag['success_count']}</td>
                <td class="err">{dag['failed_count']}</td>
            </tr>
"""
    
    html += """
        </tbody>
    </table>
</div>

<script>
    function filterTable() {
        const filter = document.getElementById("search").value.toLowerCase();
        const table = document.getElementById("dagTable");
        const rows = table.getElementsByTagName("tr");
        
        for (let i = 1; i < rows.length; i++) {
            const dagId = rows[i].getElementsByTagName("td")[0];
            if (dagId) {
                const txtValue = dagId.textContent || dagId.innerText;
                rows[i].style.display = txtValue.toLowerCase().includes(filter) ? "" : "none";
            }
        }
    }
</script>

</body>
</html>"""
    
    # Save to a location accessible by webserver
    output_path = "/opt/airflow/logs/dashboard.html"
    with open(output_path, "w") as f:
        f.write(html)
    
    print(f"Dashboard generated at: {output_path}")

with DAG(
    dag_id='generate_dag_dashboard',
    start_date=datetime(2025, 1, 1),
    schedule='*/5 * * * *',  # Every 5 minutes
    catchup=False,
    tags=['dashboard']
) as dag:
    
    generate_task = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard
    )
