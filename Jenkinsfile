pipeline {
    agent { label 'macbook' }

    options {
        disableConcurrentBuilds()
        buildDiscarder(logRotator(numToKeepStr: '10', artifactNumToKeepStr: '3'))
        timeout(time: 35, unit: 'MINUTES')
    }

    triggers {
        pollSCM('H/5 * * * *')
    }

    environment {
        PATH = "/usr/local/bin:/opt/homebrew/bin:${env.PATH}"
        COMPOSE_PROJECT_NAME = 'job-scheduler-stand'
        COMPOSE_FILE = 'docker-compose.yml:ci/compose.stand.yml'
        DEPLOY_TAG = "build-${env.BUILD_NUMBER}"
        WORKER_CAPACITY = '4'
        WORKER_URGENT_SLOTS = '0'
    }

    stages {
        stage('Build and archive') {
            steps {
                sh '''
                    set -eu
                    docker compose build scheduler-api scheduler-coordinator scheduler-worker-1
                    mkdir -p artifacts
                    for component in api coordinator worker; do
                        (
                            container=$(docker create "job-scheduler-stand-${component}:$DEPLOY_TAG")
                            trap 'docker rm "$container" >/dev/null' EXIT
                            docker cp "$container:/app/app.jar" "artifacts/scheduler-${component}.jar"
                        )
                    done
                '''
                archiveArtifacts artifacts: 'artifacts/*.jar', fingerprint: true
            }
        }

        stage('Deploy') {
            steps {
                sh '''
                    set -eu
                    docker compose up -d --no-build --wait --wait-timeout 120 \
                        scheduler-api-proxy scheduler-coordinator scheduler-worker-1
                    curl -fsS --max-time 5 --retry 20 --retry-delay 2 --retry-all-errors \
                        http://127.0.0.1:8080/api/health
                    umask 022
                    deployment_dir="$HOME/.momo-portal/deployments"
                    mkdir -p "$deployment_dir"
                    receipt=$(mktemp "$deployment_dir/job-scheduler.XXXXXXXX")
                    trap 'test ! -e "$receipt" || unlink "$receipt"' EXIT
                    printf '{"build":%s,"revision":"%s","deployedAt":"%s"}\\n' \
                        "$BUILD_NUMBER" "$(git rev-parse HEAD)" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >"$receipt"
                    chmod 644 "$receipt"
                    mv "$receipt" "$deployment_dir/job-scheduler.json"
                '''
            }
        }
    }
}
