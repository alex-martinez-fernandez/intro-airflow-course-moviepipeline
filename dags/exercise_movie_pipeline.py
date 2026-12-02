"""
## Ejercicio: Pipeline de películas 🎬

Usa la API gratuita de OMDb (https://www.omdbapi.com/) para buscar películas.

### Flujo del pipeline:

```
  fetch_movie_data  →  transform_movie_info  →  display_results
```

1. **fetch_movie_data**: pide a la API los datos de cada película.
2. **transform_movie_info**: se queda solo con los campos que nos interesan.
3. **display_results**: muestra el listado, la mejor película y el promedio.

### Conceptos que practicarás:
- Llamadas a APIs externas con requests
- Transformación de datos con diccionarios
- Paso de datos entre tareas con XCom (TaskFlow API)
- Acceso seguro a diccionarios con .get()
- Logging con el módulo logging

### Documentación oficial de Airflow

- [TaskFlow API](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html)
- [XCom](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html)
- [Conceptos: DAGs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html)
- [Logging en tareas](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/logging-monitoring/logging-tasks.html)
"""

import logging

import requests
from airflow.sdk import dag, task
from pendulum import datetime, duration

# --------------- #
# DAG Constants   #
# --------------- #

OMDB_API_URL = "https://www.omdbapi.com/"
OMDB_API_KEY = "d6d8750a"
HTTP_TIMEOUT_SECONDS = 15

# Lista de películas a buscar
# Nota: la API de OMDb usa títulos en inglés.
MOVIES_TO_SEARCH: list[str] = [
    "Wuthering Heights",
    "Ídolos",
    "Oppenheimer",
    "Inside Out 2",
    "Dune: Part Two",
    "The Wild Robot",
    "Everything Everywhere All at Once",
    "Emilia Pérez",
]

log = logging.getLogger(__name__)


# --------------- #
# DAG Definition  #
# --------------- #


@dag(
    start_date=datetime(2025, 4, 1),
    schedule=None,  # Solo ejecucion manual
    doc_md=__doc__,
    default_args={
        "owner": "Universidad",
        "retries": 2,
        "retry_delay": duration(seconds=5),
    },
    tags=["ejercicio", "educativo", "peliculas"],
    is_paused_upon_creation=True,  # El DAG se crea pausado; hay que activarlo manualmente en la UI
    catchup=False,  # No ejecuta runs pasados; solo programa desde ahora en adelante
)
def exercise_movie_pipeline():
    """Pipeline de peliculas"""

    # TAREA 1: pedir los datos a la API

    @task
    def fetch_movie_data() -> list[dict]:
        """Busca informacion de cada pelicula en la API de OMDb."""
        movie_results: list[dict] = []

        for movie_title in MOVIES_TO_SEARCH:
            # Hacemos la peticion.
            # https://www.omdbapi.com/?t=Oppenheimer&apikey=TU_KEY
            response = requests.get(
                OMDB_API_URL,
                params={"t": movie_title, "apikey": OMDB_API_KEY},
                timeout=HTTP_TIMEOUT_SECONDS,
            )

            # Si la respuesta es un error (404, 401, 500...) la tarea falla
            # y Airflow la reintenta (retries=2).
            response.raise_for_status()

            # Convertimos la respuesta (texto JSON) en un diccionario de Python
            movie_data = response.json()

            # OMDb responde "Response": "True" si encuentra la película
            # y "Response": "False" si no la encuentra.
            if movie_data.get("Response") == "True":
                movie_results.append(movie_data)
                log.info("Película encontrada: %s", movie_data.get("Title"))
            else:
                log.warning("No se encontró la película: %s", movie_title)

        log.info("Se obtuvieron %d películas.", len(movie_results))

        # Lo que devolvemos con return se guarda en XCom
        # y le llega a la siguiente tarea.
        return movie_results

    # TAREA 2: limpiar los datos
    @task
    def transform_movie_info(raw_movies: list[dict]) -> list[dict]:
        """Se queda solo con los campos que nos interesan de cada pelicula."""
        clean_movies: list[dict] = []

        for movie in raw_movies:
            # La puntuación llega como texto ("8.3") o como "N/A" si no tiene.
            rating_text = movie.get("imdbRating", "N/A")
            if rating_text == "N/A":
                rating = None  # Sin puntuacion
            else:
                rating = float(rating_text)  # "8.3" -> 8.3

            # Usamos .get(campo, valor_por_defecto) para que no falle
            # si a la pelicula le falta algon campo.
            clean_movie = {
                "title": movie.get("Title", "Desconocido"),
                "year": movie.get("Year", "Desconocido"),
                "director": movie.get("Director", "Desconocido"),
                "rating_imdb": rating,
                "genre": movie.get("Genre", "Desconocido"),
                "plot": movie.get("Plot", ""),
            }
            clean_movies.append(clean_movie)

        log.info("Se transformaron %d películas.", len(clean_movies))
        return clean_movies

    # TAREA 3: mostrar los resultados

    @task
    def display_results(movies: list[dict]) -> None:
        """Muestra el listado, la mejor peicula y el promedio."""
        if not movies:
            log.warning("No hay peliculas para mostrar.")
            return

        # 1) Listado de todas las películas con su rating
        log.info("===== LISTADO DE PELÍCULAS =====")
        for movie in movies:
            log.info(
                "%s (%s) - IMDb: %s",
                movie["title"],
                movie["year"],
                movie["rating_imdb"],
            )

        # Para la mejor y el promedio solo usamos las que tienen puntuación
        movies_with_rating = []
        for movie in movies:
            if movie["rating_imdb"] is not None:
                movies_with_rating.append(movie)

        if not movies_with_rating:
            log.warning("Ninguna pelicula tiene puntuacion IMDb.")
            return

        # 2) Mejor película: max() compara usando el rating de cada una
        best_movie = max(movies_with_rating, key=lambda m: m["rating_imdb"])
        log.info(
            "Mejor película: %s con %s",
            best_movie["title"],
            best_movie["rating_imdb"],
        )

        # 3) Promedio = suma de ratings / número de películas con rating
        total = 0
        for movie in movies_with_rating:
            total = total + movie["rating_imdb"]
        average = total / len(movies_with_rating)
        log.info("Promedio IMDb: %.2f", average)

    # -Dependencias
    # Con TaskFlow API (@task), las dependencias se crean automáticamente
    # al pasar el return de una tarea como parámetro de la siguiente.
    # Además, los datos se mueven entre tareas vía XCom sin código extra.
    raw_data = fetch_movie_data()
    clean_data = transform_movie_info(raw_data)
    display_results(clean_data)


exercise_movie_pipeline()