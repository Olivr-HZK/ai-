#!/bin/sh
set -eu
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-headless.txt
.venv/bin/python -m playwright install chromium
printf '%s\n' '依赖已安装。当前没有启动浏览器或采集；现有任务结束后再运行 ./scripts/guangdada-headless setup'
