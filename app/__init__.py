import os
from flask import Flask
from flask_sqlalchemy import SQLAlchemy
from flask_migrate import Migrate
from flask_marshmallow import Marshmallow
from flask_hashids import Hashids
from sqlalchemy import event
from app.config import config as cfg
from app import blueprints

db = SQLAlchemy()
migrate = Migrate()
ma = Marshmallow()
hashids = Hashids()

def create_app() -> Flask:
    app = Flask(__name__)

    # Usar el contexto ya resuelto por el módulo de config
    app_context = os.getenv('FLASK_CONTEXT', 'development')
    app.config.from_object(cfg.factory(app_context))

    # Inicializar extensiones
    db.init_app(app)
    migrate.init_app(app, db)
    ma.init_app(app)
    hashids.init_app(app)

    # --- Airbag: completa 'descripcion' si falta ---
    @event.listens_for(db.session, "before_flush")
    def _auto_fill_descripcion(session, flush_context, instances):
        for obj in session.new:
            # Solo si el modelo tiene ambos attrs
            if hasattr(obj, "nombre") and hasattr(obj, "descripcion"):
                desc = getattr(obj, "descripcion", None)
                if desc is None or not str(desc).strip():
                    setattr(obj, "descripcion", (getattr(obj, "nombre", "") or "").strip())


    blueprints.registrar_blueprints(app)
    
    @app.shell_context_processor
    def ctx():
        return {"app": app, "db": db}

    return app
