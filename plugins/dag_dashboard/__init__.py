from airflow.plugins_manager import AirflowPlugin
from airflow.models import DagModel, DagRun, TaskInstance
from airflow.utils.session import provide_session
from sqlalchemy import func
import os


def get_dashboard_router():
    from fastapi import APIRouter, Response
    
    router = APIRouter(prefix="/api/v2/custom-dashboard", tags=["Custom Dashboard"])

    @router.get("/dashboard")
    def dashboard():
        """Serve the dashboard HTML page"""
        template_path = os.path.join(
            os.path.dirname(__file__),
            "templates",
            "dashboard.html"
        )
        with open(template_path, "r") as f:
            html_content = f.read()
        return Response(content=html_content, media_type="text/html")

    @router.get("/summary")
    @provide_session
    def summary(session=None):
        """API endpoint for DAG summary data"""
        dag_list = session.query(
            DagModel.dag_id,
            DagModel.is_paused
        ).all()

        output = []

        for dag_id, is_paused in dag_list:
            run_count = session.query(func.count(DagRun.id))\
                .filter(DagRun.dag_id == dag_id).scalar() or 0

            last_run = session.query(func.max(DagRun.execution_date))\
                .filter(DagRun.dag_id == dag_id).scalar()

            success_count = session.query(func.count(TaskInstance.task_id))\
                .filter(TaskInstance.dag_id == dag_id,
                        TaskInstance.state == 'success').scalar() or 0

            failed_count = session.query(func.count(TaskInstance.task_id))\
                .filter(TaskInstance.dag_id == dag_id,
                        TaskInstance.state == 'failed').scalar() or 0

            output.append({
                "dag_id": dag_id,
                "is_paused": bool(is_paused),
                "run_count": int(run_count),
                "last_run_at": last_run.isoformat() if last_run else None,
                "success_count": int(success_count),
                "failed_count": int(failed_count)
            })

        return output
    
    return router


class DagDashboardPlugin(AirflowPlugin):
    name = "dag_dashboard"
    
    def on_load(self, *args, **kwargs):
        try:
            from airflow.api_fastapi.app import app
            if app is not None:
                router = get_dashboard_router()
                app.include_router(router)
        except Exception as e:
            print(f"Failed to load dashboard plugin: {e}")
