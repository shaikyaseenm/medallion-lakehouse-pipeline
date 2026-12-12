"""Package entrypoint for `python -m medallion_lakehouse`."""

from medallion_lakehouse.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
