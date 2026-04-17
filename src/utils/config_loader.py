"""
Utilidades de configuración.
Carga credenciales desde .env y parámetros de conexión desde database.yml.
Las credenciales NUNCA se almacenan en archivos YAML ni en código fuente.
"""
import os
import yaml
from pathlib import Path
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).parents[2]


def load_db_config() -> dict:
    """
    Carga la configuración de base de datos.
    - Parámetros no sensibles: config/database.yml
    - Credenciales: variables de entorno (.env)
    """
    load_dotenv(PROJECT_ROOT / ".env")

    config_path = PROJECT_ROOT / "config" / "database.yml"
    with open(config_path) as f:
        config = yaml.safe_load(f)

    db = config["database"]
    user = os.getenv("DB_USER")
    password = os.getenv("DB_PASSWORD")

    if not user or not password:
        raise EnvironmentError(
            "DB_USER y DB_PASSWORD deben estar definidos en el archivo .env"
        )

    return {
        "host": db["host"],
        "port": db["port"],
        "database": db["name"],
        "driver": db["driver"],
        "options": db.get("options", {}),
        "user": user,
        "password": password,
    }


def get_jdbc_url(db_config: dict) -> str:
    """Construye la URL JDBC a partir del config."""
    opts = "&".join(f"{k}={v}" for k, v in db_config["options"].items())
    return (
        f"jdbc:mysql://{db_config['host']}:{db_config['port']}"
        f"/{db_config['database']}?{opts}"
    )


def get_data_path(layer: str, table: str) -> Path:
    """Retorna la ruta estándar para una capa y tabla dadas."""
    return PROJECT_ROOT / "data" / layer / table
