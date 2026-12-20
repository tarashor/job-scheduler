# CI/CD на MacBook

Jenkins зберігає історію збірок і JAR-файли у томі Docker. Агент на MacBook виконує збірку та розгортає Compose-проєкт `job-scheduler-stand` в установленому Docker Desktop. Генератор навантаження k6 і його звіти залишаються на основному Mac.

## Запуск порталу

На MacBook, у корені копії цього репозиторію, запустіть Jenkins. Для Compose-конфігурації стенда потрібен Docker Compose 2.24.4 або новіший.

```bash
export PATH="/usr/local/bin:$PATH"
export DOCKER_HOST="unix://$HOME/.docker/run/docker.sock"
docker compose -f ci/compose.jenkins.yml up -d
docker compose -f ci/compose.jenkins.yml exec jenkins cat /var/jenkins_home/secrets/initialAdminPassword
```

На основному комп’ютері відкрийте тунель до обох сервісів.

```bash
ssh -N -o ExitOnForwardFailure=yes \
  -L 127.0.0.1:8787:127.0.0.1:8787 \
  -L 127.0.0.1:18080:127.0.0.1:8080 \
  -L 127.0.0.1:8888:127.0.0.1:8888 \
  TarasRemote@192.168.1.111
```

- Відкрийте [Jenkins](http://127.0.0.1:8787/), увійдіть за початковим кодом і створіть адміністратора. Для цього пайплайна потрібні плагіни Git і Pipeline.
- У **Manage Jenkins → Nodes** задайте вбудованому вузлу 0 виконавців і створіть постійний вузол з назвою та міткою `macbook` і одним виконавцем. Виберіть **Launch agent by connecting it to the controller**. На MacBook під користувачем Docker Desktop запустіть команду з картки вузла з Java 21 і параметром `-webSocket`. Команда повинна використовувати адресу контролера `http://127.0.0.1:8787/`. Перевірте, що `docker compose version` і `docker info` працюють під цим користувачем.
- Створіть **Pipeline** `job-scheduler` і виберіть **Pipeline script from SCM → Git**. Вкажіть `https://github.com/tarashor/job-scheduler.git`, гілку для деплою та шлях `Jenkinsfile`. Для перевірки на Momo використовується гілка `*/codex/jenkins-momo`. Після першого ручного запуску Jenkins опитуватиме GitHub кожні п’ять хвилин. У журналі автоматичної збірки з’явиться **Started by an SCM change**, а JAR-файли будуть доступні в **Artifacts**.

## Деплой і тест навантаження

Пайплайн Jenkins запускає Gradle-тести, збирає образи, архівує JAR-файли з цих образів і запускає на Momo один API, один координатор і один воркер із чотирма слотами. [Дашборд job-scheduler](http://127.0.0.1:18080/)

Після деплою відкрийте SSH-тунель і дочекайтеся порожньої черги. Виконайте цю команду на основному Mac з установленим k6, у корені локальної копії репозиторію.

```bash
TASKS_PER_SECOND=6 \
K6_WEB_DASHBOARD=true K6_WEB_DASHBOARD_PORT=-1 K6_WEB_DASHBOARD_PERIOD=2s \
K6_WEB_DASHBOARD_EXPORT="/tmp/job-scheduler-k6-$(date +%Y%m%d-%H%M%S).html" \
  k6 run ci/scheduler-load.js
```

k6 надсилає завдання через `http://127.0.0.1:18080` протягом 30 секунд. Для інших прогонів виберіть 2 або 4 завдання/с. Термінал покаже p95 відповіді API та пропущені ітерації, а HTML-звіт збережеться в `/tmp` основного Mac.

Для наступного проєкту створіть окремий Pipeline у тому самому Jenkins. Власні назви Compose-проєктів і порти дозволять розгортати застосунки незалежно.

## Портал проєктів

Коли стенд job-scheduler запущений, виконайте на Momo під `TarasRemote`:

```bash
mkdir -p "$HOME/.momo-portal/deployments"
chmod 755 "$HOME/.momo-portal/deployments"
docker compose -f ci/compose.portal.yml up -d --build
```

[Портал Momo](http://192.168.1.111:8888/) і [дашборд job-scheduler у режимі перегляду](http://192.168.1.111:8888/job-scheduler/) відкриваються без SSH-тунелю з пристроїв у локальній мережі. Дашборд показує чергу, воркерів і останні завдання. Jenkins відкривається через SSH-тунель. Якщо IP Momo зміниться, оновіть `PORTAL_LAN_IP`, адресу керування в порталі й конфігурацію Caddy.

Портал перевіряє API та стан воркерів кожні десять секунд. Jenkins записує час і номер деплою після успішної перевірки API. До першого такого деплою портал показує стан застосунку, а поле дати лишається без запису.

## Керування завданнями в локальній мережі

Кнопка **Керувати завданнями** відкриває [HTTPS-дашборд](https://192.168.1.111:8443/). Caddy приймає запити з підмережі `192.168.1.0/24`, перевіряє логін і пароль та передає запити до API job-scheduler на loopback-адресі Momo. Запити на зміну завдань приймаються з адреси HTTPS-дашборда.

Сервіс `com.momo.scheduler-control` запускається під `TarasRemote` через launchd. Конфігурація, серверний ключ і хеш пароля зберігаються в `~/.momo-control` на Momo. На комп’ютері, з якого відкриватимете дашборд, додайте його TLS-сертифікат до Keychain Access з довірою SSL для `192.168.1.111`. Для іншої IP-адреси знадобиться сертифікат із новою адресою.

## Автозапуск після перезавантаження Momo

Після перезавантаження розблокуйте FileVault і увійдіть у macOS під `TarasRemote`. У його графічному сеансі launchd запускає Docker Desktop, Jenkins-агента та HTTPS-вхід. Docker відновлює Jenkins, портал і контейнери job-scheduler за політикою `unless-stopped`. Якщо контейнер зупинено вручну, запустіть його через Compose.

Для встановлення автозапуску Docker на чистому обліковому записі виконайте в терміналі Momo під `TarasRemote`:

```bash
mkdir -p "$HOME/Library/LaunchAgents"
install -m 644 ci/com.momo.docker-desktop.plist "$HOME/Library/LaunchAgents/com.momo.docker-desktop.plist"
launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/com.momo.docker-desktop.plist"
```

Коли контейнери відновляться, відкрийте [портал Momo](http://192.168.1.111:8888/) або [HTTPS-дашборд керування](https://192.168.1.111:8443/) з основного Mac.
