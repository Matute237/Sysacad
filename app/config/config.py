import os
from pathlib import Path
from dotenv import load_dotenv
from typing import Type

# ---------------------------------------------------------------------
# Carga .env si existe (en Docker compose ya vienen por env_file, pero
# fuera de Docker esto permite correr local sin exportar variables).
# ---------------------------------------------------------------------
basedir = Path(__file__).resolve().parents[2]
dotenv_path = basedir / '.env'
if dotenv_path.exists():
    load_dotenv(dotenv_path)

# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------
def env_bool(name: str, default: bool = False) -> bool:
    val = os.getenv(name)
    if val is None:
        return default
    return str(val).strip().lower() in ('1', 'true', 'yes', 'on')

def first_nonempty(*values: str | None) -> str | None:
    for v in values:
        if v and str(v).strip():
            return v.strip()
    return None

# Contexto (compat: FLASK_CONTEXT o FLASK_ENV)
FLASK_CONTEXT = os.getenv("FLASK_CONTEXT")
if not FLASK_CONTEXT:
    env = os.getenv("FLASK_ENV", "development").lower()
    # normalizo a tus nombres
    FLASK_CONTEXT = "production" if env == "production" else ("testing" if env == "testing" else "development")

# Logs de ayuda solo en dev
if FLASK_CONTEXT == "development":
    print(">>> Cargando config.py")
    print(">>> .env:", dotenv_path)
    print(">>> FLASK_CONTEXT:", FLASK_CONTEXT)
    print(">>> FLASK_ENV:", os.getenv("FLASK_ENV"))
    print(">>> DEV_DATABASE_URI:", os.getenv("DEV_DATABASE_URI"))
    print(">>> SQLALCHEMY_DATABASE_URI:", os.getenv("SQLALCHEMY_DATABASE_URI"))
    print(">>> DATABASE_URL:", os.getenv("DATABASE_URL"))

# ---------------------------------------------------------------------
# Resolución de la URI de base de datos:
# 1) SQLALCHEMY_DATABASE_URI (preferida)
# 2) DATABASE_URL (alias común)
# 3) *_DATABASE_URI según contexto
# 4) Defaults seguros (incluye uno “docker-friendly” con host 'db')
# ---------------------------------------------------------------------
DEFAULTS = {
    "testing":    "sqlite:///:memory:",
    "development":"postgresql+psycopg://sysacad:secret@db:5432/sysacad",  # docker-friendly
    "production": "postgresql+psycopg://sysacad:secret@db:5432/sysacad",  # ajustalo si usás otra credencial en prod
}

def resolve_db_uri(context: str) -> str:
    # Prioridades de entorno (útiles en Docker/Heroku/etc.)
    uri = first_nonempty(
        os.getenv("SQLALCHEMY_DATABASE_URI"),
        os.getenv("DATABASE_URL")
    )
    if uri:
        return uri

    # Compatibilidad con tu esquema anterior de URIs por contexto
    mapping = {
        "testing":    os.getenv("TEST_DATABASE_URI"),
        "development":os.getenv("DEV_DATABASE_URI"),
        "production": os.getenv("PROD_DATABASE_URI"),
    }
    uri = mapping.get(context)
    if uri and uri.strip():
        return uri.strip()

    # Fallbacks seguros
    return DEFAULTS.get(context, DEFAULTS["development"])

# ---------------------------------------------------------------------
# Configs
# ---------------------------------------------------------------------
class Config(object):
    TESTING = False
    DEBUG = False

    # Flags SQLAlchemy
    SQLALCHEMY_TRACK_MODIFICATIONS = env_bool("SQLALCHEMY_TRACK_MODIFICATIONS", False)
    SQLALCHEMY_RECORD_QUERIES      = env_bool("SQLALCHEMY_RECORD_QUERIES", True)
    SQLALCHEMY_ECHO                = env_bool("SQLALCHEMY_ECHO", False)

    # Hashids (defaults para no romper si faltan)
    HASHIDS_MIN_LENGTH = int(os.getenv('HASHIDS_MIN_LENGTH', '8'))
    HASHIDS_ALPHABET   = os.getenv('HASHIDS_ALPHABET', 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890')
    HASHIDS_SALT       = os.getenv('HASHIDS_SALT', 'change-me')

    SECRET_KEY = os.getenv('SECRET_KEY', 'dev-secret')

    # URI resuelta centralmente
    SQLALCHEMY_DATABASE_URI = resolve_db_uri(FLASK_CONTEXT)

    @staticmethod
    def init_app(app):
        pass

class TestConfig(Config):
    TESTING = True
    DEBUG = True
    SQLALCHEMY_TRACK_MODIFICATIONS = True
    # En testing, si no se pasó explícitamente, usar memoria
    SQLALCHEMY_DATABASE_URI = first_nonempty(
        os.getenv('TEST_DATABASE_URI'),
        "sqlite:///:memory:"
    )

class DevelopmentConfig(Config):
    DEBUG = True
    SQLALCHEMY_TRACK_MODIFICATIONS = True
    SQLALCHEMY_ECHO = True  # útil para ver SQL en consola
    # Si existe una DEV_DATABASE_URI la priorizo; si no, lo que resolvió Config
    SQLALCHEMY_DATABASE_URI = first_nonempty(
        os.getenv('DEV_DATABASE_URI'),
        Config.SQLALCHEMY_DATABASE_URI
    )

class ProductionConfig(Config):
    SQLALCHEMY_RECORD_QUERIES = False
    SQLALCHEMY_ECHO = False
    SQLALCHEMY_DATABASE_URI = first_nonempty(
        os.getenv('PROD_DATABASE_URI'),
        Config.SQLALCHEMY_DATABASE_URI
    )

    @classmethod
    def init_app(cls, app):
        Config.init_app(app)

def factory(app_context: str) -> Type[Config]:
    """Devuelve la CLASE de config según el contexto ('testing'|'development'|'production')."""
    configuration: dict[str, Type[Config]] = {
        'testing': TestConfig,
        'development': DevelopmentConfig,
        'production': ProductionConfig
    }
    config_class = configuration.get(app_context)
    if config_class is None:
        raise ValueError(
            f"Contexto inválido: '{app_context}'. Debe ser 'testing', 'development' o 'production'."
        )
    return config_class
