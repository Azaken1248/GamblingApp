#!/bin/bash
# start_terminal_async.sh
ttyd -W -t titleFixed="AzaStake (Async)" -p 7778 .venv/bin/python -u main.py
