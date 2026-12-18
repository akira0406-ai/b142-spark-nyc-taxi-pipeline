from src.charts import make_charts
from src.fetch import fetch_all
from src.pipeline import run_pipeline

if __name__ == "__main__":
    fetch_all()
    run_pipeline()
    make_charts()
