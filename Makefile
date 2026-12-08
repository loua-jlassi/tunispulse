PY ?= .venv/bin/python

.PHONY: install train test local stop

install:
	python3.12 -m venv .venv
	.venv/bin/pip install -r requirements.txt

train:
	$(PY) ml/train.py

test:
	$(PY) -m pytest -q

local:
	bash scripts/run_local.sh

stop:
	bash scripts/stop_local.sh
