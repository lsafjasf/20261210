.PHONY: test test-verbose acceptance quick clean

test:
	python3 -m unittest discover -s tests

test-verbose:
	python3 -m unittest discover -s tests -v

acceptance:
	python3 acceptance.py

quick:
	python3 acceptance.py --quick

clean:
	rm -rf .tmp __pycache__ wal_rotation/__pycache__ tests/__pycache__
