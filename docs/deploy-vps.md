# Установка proxy-llm на VPS

Пошаговая инструкция для чистого сервера Ubuntu 22.04 / 24.04 с root-доступом.

## Что нужно

- VPS с Ubuntu и root по SSH.
- Открытые входящие порты `22`, `80`, `443` (80 и 443 нужны для HTTPS-сертификата).
- Исходящий UDP на порт `2408` до Cloudflare (нужен для WARP).
- Имя для HTTPS: свой домен с A-записью на IP сервера. Если домена нет, подойдёт `IP-С-ДЕФИСАМИ.sslip.io`, например `203-0-113-10.sslip.io`.

Ниже `SERVER_IP` — адрес вашего VPS, `GATEWAY_HOST` — домен для HTTPS.

## 1. Подготовка сервера

```bash
ssh root@SERVER_IP
apt-get update
apt-get install -y curl ca-certificates git python3
```

Caddy (веб-сервер для HTTPS):

```bash
apt-get install -y debian-keyring debian-archive-keyring apt-transport-https
curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/gpg.key' | gpg --dearmor -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt' > /etc/apt/sources.list.d/caddy-stable.list
apt-get update
apt-get install -y caddy
```

## 2. Сборка бинарника

Вариант А — собрать на своём компьютере (нужен Go 1.24+):

```bash
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o proxy-llm-linux ./cmd/opencode2api
scp proxy-llm-linux root@SERVER_IP:/opt/proxy-llm/proxy-llm
```

Вариант Б — собрать на сервере из репозитория:

```bash
# установить Go 1.24 с https://go.dev/dl/ , затем:
git clone https://github.com/<АККАУНТ>/proxy-llm.git /root/proxy-llm
cd /root/proxy-llm
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /opt/proxy-llm/proxy-llm ./cmd/opencode2api
```

Для закрытого репозитория используйте токен GitHub: `git clone https://<ТОКЕН>@github.com/<АККАУНТ>/proxy-llm.git`.

## 3. Конфигурация

```bash
mkdir -p /opt/proxy-llm
chmod 700 /opt/proxy-llm
cp /root/proxy-llm/config.example.json /opt/proxy-llm/config.json   # или scp файла
chmod 600 /opt/proxy-llm/config.json
```

Отредактируйте `/opt/proxy-llm/config.json`. Минимум, что нужно поменять:

| Поле | Значение |
| --- | --- |
| `listen` | `127.0.0.1:8080` (API только с самого сервера; наружу его отдаёт Caddy) |
| `server_keys` | свой длинный случайный ключ, например из `openssl rand -hex 32` |
| `anonymous` | `true`, если нет ключей Zen/Go |
| `warp.enabled` | `true` |
| `free_proxies.enabled` | `true` |
| `providers.freebuff.enabled` | `false`, если нет токенов Freebuff |
| `chain.auto_failover` | `true` |
| `webui.enabled` | `true` |
| `webui.listen` | `127.0.0.1:8081` (WebUI только через SSH-туннель, не в интернет) |
| `webui.username`, `webui.password` | логин и пароль администратора, пароль смените после первого входа |

`config.json` содержит ключи и пароли. В git он не попадает (см. `.gitignore`).

## 4. Служба systemd

```bash
cat > /etc/systemd/system/proxy-llm.service <<'EOF'
[Unit]
Description=proxy-llm free-model failover gateway
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/opt/proxy-llm/proxy-llm -config /opt/proxy-llm/config.json
WorkingDirectory=/opt/proxy-llm
Environment=GOMEMLIMIT=650MiB
Restart=always
RestartSec=5
LimitNOFILE=65535
TimeoutStopSec=20

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now proxy-llm
systemctl status proxy-llm --no-pager
```

Проверка на сервере:

```bash
curl -s http://127.0.0.1:8080/healthz
curl -s -H "Authorization: Bearer <ВАШ_КЛЮЧ>" http://127.0.0.1:8080/v1/models | head -c 400
```

В `/healthz` должно быть `"status":"ok"` и `warp` со статусом `ready` (WARP поднимается несколько секунд после старта).

## 5. HTTPS через Caddy

Замените `GATEWAY_HOST` на свой домен (или на `sslip.io`-имя из раздела «Что нужно»):

```bash
cat > /etc/caddy/Caddyfile <<'EOF'
GATEWAY_HOST {
	encode zstd gzip
	reverse_proxy 127.0.0.1:8080 {
		flush_interval -1
	}
	log {
		output file /var/log/caddy/proxy-llm.log {
			roll_size 10mb
			roll_keep 3
		}
	}
}
EOF

sed -i "s/GATEWAY_HOST/ВАШ-ДОМЕН/" /etc/caddy/Caddyfile
systemctl reload caddy
```

Caddy сам получит сертификат Let's Encrypt, если DNS уже указывает на сервер и порты 80/443 открыты.

Проверка снаружи (со своего компьютера):

```bash
curl -s https://ВАШ-ДОМЕН/healthz
curl -s https://ВАШ-ДОМЕН/v1/chat/completions \
  -H "Authorization: Bearer <ВАШ_КЛЮЧ>" \
  -H "Content-Type: application/json" \
  -d '{"model":"auto","messages":[{"role":"user","content":"Привет"}]}'
```

Адрес для клиентов (OpenAI-совместимые): `https://ВАШ-ДОМЕН/v1`. Для Anthropic-совместимых (Claude Code и др.): `https://ВАШ-ДОМЕН`.

## 6. Доступ к WebUI через SSH-туннель

WebUI слушает только `127.0.0.1:8081` на сервере. Пробросьте порт:

```bash
ssh -L 8081:127.0.0.1:8081 -L 8080:127.0.0.1:8080 root@SERVER_IP
```

Откройте в браузере `http://127.0.0.1:8081` и войдите с логином/паролем из `webui` в `config.json`.

## 7. Автотуннель и установка конфигов агентам в один клик (macOS, Linux, Windows)

На удалённом компьютере, которому нужен доступ к шлюзу, скопируйте папку `scripts` из проекта и запустите установку. Скрипт сам поднимает SSH-туннель до VPS, переподключается при обрыве и прописывает автозапуск при входе в систему.

**macOS и Linux** (из папки проекта):

```bash
VPS_HOST=SERVER_IP API_KEY=<ВАШ_КЛЮЧ> PUBLIC_BASE_URL=https://ВАШ-ДОМЕН bash scripts/tunnel.sh install
```

**Windows** (нужен встроенный OpenSSH Client; PowerShell):

```powershell
$env:VPS_HOST="SERVER_IP"; $env:API_KEY="<ВАШ_КЛЮЧ>"; $env:PUBLIC_BASE_URL="https://ВАШ-ДОМЕН"
.\scripts\tunnel.cmd install
```

Скрипт создаёт SSH-ключ, копирует его на сервер, ставит автозапуск (macOS — LaunchAgent, Linux — systemd user service или cron `@reboot`, Windows — задача планировщика при входе), открывает локальные порты `8080` (API) и `8081` (WebUI) и запускает локальный мост `scripts/agent-bridge.py` на `127.0.0.1:8082`.

Первый раз ключ копируется по паролю root. В Linux можно передать `VPS_PASSWORD=<пароль root>` (если установлен `sshpass`), иначе скрипт попросит пароль один раз. В Windows пароль запрашивается один раз при установке. Если ключ уже скопирован через `ssh-copy-id`, пароль не нужен.

Управление:

```bash
bash scripts/tunnel.sh status      # macOS / Linux
.\scripts\tunnel.cmd status        # Windows
bash scripts/tunnel.sh uninstall   # удалить автозапуск
.\scripts\tunnel.cmd uninstall     # Windows
```

На Windows для моста агентов нужен Python; без него туннель всё равно работает. На Linux для автозапуска без входа в систему выполните `sudo loginctl enable-linger <пользователь>`.

После этого в WebUI на странице **Models & Agents** доступны все модели шлюза и кнопка установки настроек в OpenCode, Hermes, Claude Code, Codex, Cline, Continue, Aider, OpenClaw и любой другой агент.

## 8. Обновление версии

```bash
# собрать новый бинарник и скопировать:
scp proxy-llm-linux root@SERVER_IP:/opt/proxy-llm/proxy-llm.new
ssh root@SERVER_IP '
  cp /opt/proxy-llm/proxy-llm /opt/proxy-llm/proxy-llm.bak-$(date +%Y%m%d-%H%M%S) &&
  install -m 755 /opt/proxy-llm/proxy-llm.new /opt/proxy-llm/proxy-llm &&
  systemctl restart proxy-llm &&
  sleep 2 && systemctl is-active proxy-llm && curl -fsS http://127.0.0.1:8080/healthz
'
```

Перед обновлением сохраните `config.json`. После рестарта сессии WebUI сбрасываются, войдите заново. SSH-туннель переподключается сам.

## Заметки по безопасности

- Держите API и WebUI на `127.0.0.1`. Наружу отдавайте только API через HTTPS.
- Не коммитьте `config.json`, `config.json.bak*`, `*.rotation.json`, `*.availability.json` и `~/.config/proxy-llm/client.json`.
- Ограничьте доступ к WebUI: не публикуйте порт `8081` и не открывайте его в firewall.
- Ключи и пароли хранятся в `config.json` в открытом виде (пароль WebUI — в виде хеша). Права на файл — `600`.
