from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    app_env: str = "development"
    symbol: str = "btcusdt"
    binance_spot_rest: str = "https://api.binance.com"
    binance_spot_ws: str = "wss://stream.binance.com:9443/stream"
    price_bucket: float = 10.0
    footprint_window_seconds: int = 60
    max_book_levels: int = 100
    event_db_path: str = "data/btc_orderflow.sqlite3"

settings = Settings()
