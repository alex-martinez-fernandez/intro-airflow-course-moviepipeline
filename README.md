# Airflow Movie Pipeline – Next Digital Intro to Airflow Course

Work completed as a participant in the **Apache Airflow workshop by Next Digital**. The repository contains the final course exercise, an ETL pipeline for movie data orchestrated with Apache Airflow, along with the example DAGs, tests and a notebook reviewing the theory covered in the sessions.

## Credits

This project is based on the original course repository created by **[vpradas-next](https://github.com/vpradas-next)**:

> [vpradas-next/next-digital-intro-airflow-course](https://github.com/vpradas-next/next-digital-intro-airflow-course)

The base structure, example material and exercise statements belong to the original author and to Next Digital. My contribution is the solution to the exercises, the notebook and the additional DAGs listed below.

## Contents

| Path | Description |
|---|---|
| `dags/exercise_movie_pipeline.py` | Final course exercise: ETL DAG for movie data built with Airflow tasks and dependencies |
| `dags/ETLExampleDag.py`, `dags/exampledag.py` | Example DAGs worked through during the sessions |
| `Notebook.ipynb` | Theory review of Airflow concepts and checks of the functions used in the pipeline |
| `tests/dags/test_dag_example.py` | DAG integrity tests |
| `learning-airflow/` | Astro CLI project used to run Airflow locally with Docker (galaxies ETL example, custom functions and data) |

## Running the Astro project locally

Requirements: [Docker](https://www.docker.com/) and the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli).

```bash
cd learning-airflow
astro dev start
```

The Airflow UI will be available at `http://localhost:8080`.

To stop the environment:

```bash
astro dev stop
```

## Technologies

Apache Airflow · Python · Docker · Astro CLI · Jupyter

## Author

**Alex Martínez Fernández**, Biomedical Engineering student at Universidad CEU San Pablo
GitHub: [alex-martinez-fernandez](https://github.com/alex-martinez-fernandez)
