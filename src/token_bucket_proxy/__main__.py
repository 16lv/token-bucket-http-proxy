"""Module entry point for `python -m token_bucket_proxy`."""

from .proxy import main

if __name__ == "__main__":
    raise SystemExit(main())
