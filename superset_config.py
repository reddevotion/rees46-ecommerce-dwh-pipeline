import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "portfolio_super_secret_key_change_me")

SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
    f"@postgres:5432/superset"
)

WTF_CSRF_ENABLED = False
