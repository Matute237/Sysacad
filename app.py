import os
import logging
from app import create_app

# Logging básico
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

# Crear la app
app = create_app()

if __name__ == '__main__':
    # Vars de entorno para flexibilidad en Docker/local
    debug = os.getenv("FLASK_ENV", "development") == "development"
    port = int(os.getenv("PORT", "5000"))
    app.run(host="0.0.0.0", debug=debug, port=port)
