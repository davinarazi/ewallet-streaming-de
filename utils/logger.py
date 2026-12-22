import logging
from pathlib import Path

LOG_DIR = Path(__file__).resolve().parent.parent / "logs"
FORMAT = "%(asctime)s | %(levelname)-5s | %(name)s | %(message)s"


def get_logger(name):
    LOG_DIR.mkdir(exist_ok=True)
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)

    if not logger.handlers:
        formatter = logging.Formatter(FORMAT)

        ke_layar = logging.StreamHandler()
        ke_layar.setFormatter(formatter)

        ke_file = logging.FileHandler(LOG_DIR / f"{name}.log")
        ke_file.setFormatter(formatter)

        logger.addHandler(ke_layar)
        logger.addHandler(ke_file)
        
    return logger