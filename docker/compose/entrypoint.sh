#!/usr/bin/env bash
set -Eeuo pipefail

OTB_HOME=/data/opentenbase
OTB_INSTANCE_NAME="${OTB_INSTANCE_NAME:-opentenbase}"
OTB_PORT="${OTB_PORT:-11000}"
OTB_VERSION="${OTB_VERSION:-5.0}"
OTB_SSH_PASSWORD="${OTB_SSH_PASSWORD:-opentenbase}"
OTB_PACKAGE="/opt/opentenbase-${OTB_VERSION}-i.x86_64.tar.gz"
OTB_INSTALL_HOME="${OTB_HOME}/install/opentenbase/${OTB_VERSION}"
OTB_DATA_HOME="${OTB_HOME}/run/instance/${OTB_INSTANCE_NAME}/dn0001/data"
OTB_INSTALLED_MARKER="${OTB_HOME}/run/.installed"
OTB_INITIALIZED_MARKER="${OTB_HOME}/run/.initialized"
OTB_INSTALL_LOG="${OTB_HOME}/run/install.log"

export PATH="/opt/opentenbase/bin:${PATH}"
OTB_LD_LIBRARY_PATH=/opt/opentenbase/lib

log() {
    printf '[OpenTenBase] %s\n' "$*"
}

otb_exec() {
    env LD_LIBRARY_PATH="${OTB_LD_LIBRARY_PATH}" "$@"
}

require_package() {
    if [[ ! -f "${OTB_PACKAGE}" ]]; then
        log "Package not found: ${OTB_PACKAGE}"
        exit 1
    fi
}

require_commands() {
    local tool

    for tool in ss ssh scp sshpass; do
        if ! command -v "${tool}" >/dev/null 2>&1; then
            log "Required command not found: ${tool}"
            exit 1
        fi
    done
}

prepare_directories() {
    rm -f /run/nologin /var/run/nologin
    mkdir -p "${OTB_HOME}/install" "${OTB_HOME}/run" /run/sshd
    chown opentenbase:opentenbase "${OTB_HOME}" "${OTB_HOME}/install" "${OTB_HOME}/run"
}

prepare_ssh() {
    local ssh_dir="${OTB_HOME}/.ssh"

    mkdir -p "${ssh_dir}"
    cat > "${ssh_dir}/config" <<EOF
Host *
    StrictHostKeyChecking no
    UserKnownHostsFile /dev/null
    GSSAPIAuthentication no
    LogLevel ERROR
EOF
    if [[ ! -f "${ssh_dir}/id_rsa" ]]; then
        ssh-keygen -q -t rsa -b 4096 -N '' -f "${ssh_dir}/id_rsa"
    fi
    touch "${ssh_dir}/authorized_keys"
    if ! grep -qF "$(cat "${ssh_dir}/id_rsa.pub")" "${ssh_dir}/authorized_keys"; then
        cat "${ssh_dir}/id_rsa.pub" >> "${ssh_dir}/authorized_keys"
    fi

    chmod 0700 "${ssh_dir}"
    chmod 0600 "${ssh_dir}/authorized_keys" "${ssh_dir}/config" "${ssh_dir}/id_rsa"
    chown -R opentenbase:opentenbase "${ssh_dir}"

    echo "opentenbase:${OTB_SSH_PASSWORD}" | chpasswd
    ssh-keygen -A
    /usr/sbin/sshd
}

verify_scp() {
    local password_q
    local probe="${OTB_HOME}/.scp-probe"
    local remote="${OTB_HOME}/.scp-probe.remote"

    printf -v password_q '%q' "${OTB_SSH_PASSWORD}"
    printf 'OpenTenBase SCP probe\n' > "${probe}"
    chown opentenbase:opentenbase "${probe}"
    rm -f "${remote}"

    log "Verifying SCP without OpenTenBase libraries"
    if ! su opentenbase -s /bin/bash -c \
        "cd '${OTB_HOME}' && sshpass -p ${password_q} scp -o StrictHostKeyChecking=no -P 22 '${probe}' opentenbase@127.0.0.1:'${remote}'"; then
        log "SCP verification failed without OpenTenBase libraries"
        exit 1
    fi

    rm -f "${remote}"
    log "Verifying SCP with OpenTenBase libraries"
    if ! su opentenbase -s /bin/bash -c \
        "cd '${OTB_HOME}' && env LD_LIBRARY_PATH='${OTB_LD_LIBRARY_PATH}' sshpass -p ${password_q} scp -o StrictHostKeyChecking=no -P 22 '${probe}' opentenbase@127.0.0.1:'${remote}'"; then
        log "SCP verification failed with OpenTenBase libraries"
        exit 1
    fi

    rm -f "${probe}" "${remote}"
    log "SCP verification completed"
}

write_config() {
    cat > "${OTB_HOME}/config.ini" <<EOF
[instance]
name=${OTB_INSTANCE_NAME}
type=centralized
package=${OTB_PACKAGE}

[datanodes]
master=127.0.0.1
nodes-per-server=1
conf=${OTB_HOME}/postgres.conf

[server]
ssh-user=opentenbase
ssh-password=${OTB_SSH_PASSWORD}
ssh-port=22

[log]
level=INFO
EOF

    touch "${OTB_HOME}/postgres.conf"
    chown opentenbase:opentenbase "${OTB_HOME}/config.ini" "${OTB_HOME}/postgres.conf"
}

mark_initialized() {
    touch "${OTB_INITIALIZED_MARKER}"
    chown opentenbase:opentenbase "${OTB_INITIALIZED_MARKER}"
}

mark_installed() {
    touch "${OTB_INSTALLED_MARKER}"
    chown opentenbase:opentenbase "${OTB_INSTALLED_MARKER}"
}

install_cluster() {
    local install_status=0

    if [[ -f "${OTB_INSTALLED_MARKER}" && -f "${OTB_DATA_HOME}/PG_VERSION" && -x "${OTB_INSTALL_HOME}/bin/pg_ctl" ]]; then
        log "Existing cluster found, skipping installation"
        return
    fi

    if [[ -e "${OTB_DATA_HOME}" || -e "${OTB_INSTALL_HOME}" ]]; then
        log "Incomplete previous installation detected, resetting it"
    fi

    rm -f "${OTB_INSTALLED_MARKER}" "${OTB_INITIALIZED_MARKER}" "${OTB_HOME}/run/.init-scripts-complete"
    rm -rf "${OTB_INSTALL_HOME}" "${OTB_HOME}/run/instance/${OTB_INSTANCE_NAME}"
    log "Initializing the centralized cluster (this only happens on first start)"
    timeout 10m su opentenbase -s /bin/bash -c \
        "cd '${OTB_HOME}' && env LD_LIBRARY_PATH='${OTB_LD_LIBRARY_PATH}' /opt/opentenbase/bin/opentenbase_ctl install -c '${OTB_HOME}/config.ini'" \
        2>&1 | tee "${OTB_INSTALL_LOG}" || install_status=$?

    if [[ "${install_status}" -ne 0 || ! -f "${OTB_DATA_HOME}/PG_VERSION" || ! -x "${OTB_INSTALL_HOME}/bin/pg_ctl" ]]; then
        log "Cluster installation failed (exit code ${install_status})"
        tail -n 100 "${OTB_INSTALL_LOG}" 2>/dev/null || true
        tail -n 100 "${OTB_DATA_HOME}/pg_ctl_start.log" 2>/dev/null || true
        find "${OTB_DATA_HOME}/pg_log" -type f -name '*.csv' -print -exec tail -n 40 {} \; 2>/dev/null || true
        rm -rf "${OTB_INSTALL_HOME}" "${OTB_HOME}/run/instance/${OTB_INSTANCE_NAME}"
        exit 1
    fi

    mark_installed
    log "Cluster installation completed"
}

start_cluster() {
    if otb_exec /opt/opentenbase/bin/pg_isready -q -h 127.0.0.1 -p "${OTB_PORT}" -U opentenbase -d postgres; then
        log "OpenTenBase is already running"
        return
    fi

    log "Starting OpenTenBase"
    su opentenbase -s /bin/bash -c \
        "cd '${OTB_HOME}' && env LD_LIBRARY_PATH='${OTB_INSTALL_HOME}/lib' '${OTB_INSTALL_HOME}/bin/opentenbase_ctl' start -c '${OTB_HOME}/config.ini'"
}

wait_for_database() {
    local attempt

    for attempt in $(seq 1 90); do
        if otb_exec /opt/opentenbase/bin/pg_isready -q -h 127.0.0.1 -p "${OTB_PORT}" -U opentenbase -d postgres; then
            log "OpenTenBase is ready on port ${OTB_PORT}"
            return
        fi
        sleep 2
    done

    log "OpenTenBase did not become ready within 180 seconds"
    tail -n 100 "${OTB_DATA_HOME}/pg_ctl_start.log" 2>/dev/null || true
    find "${OTB_DATA_HOME}/pg_log" -type f -name '*.csv' -print -exec tail -n 40 {} \; 2>/dev/null || true
    exit 1
}

ensure_demo_database() {
    local exists

    exists="$(otb_exec /opt/opentenbase/bin/psql -X -h 127.0.0.1 -p "${OTB_PORT}" -U opentenbase -d postgres \
        -tAc "SELECT 1 FROM pg_database WHERE datname = 'demo'")"
    if [[ "${exists}" != "1" ]]; then
        log "Creating demo database"
        otb_exec /opt/opentenbase/bin/psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "${OTB_PORT}" \
            -U opentenbase -d postgres -c "CREATE DATABASE demo"
    fi
}

run_init_scripts() {
    local marker="${OTB_HOME}/run/.init-scripts-complete"
    local script
    local scripts=()

    if [[ -f "${marker}" ]]; then
        mark_initialized
        return
    fi

    ensure_demo_database
    shopt -s nullglob
    scripts=(/docker-entrypoint-initdb.d/*.sql)
    for script in "${scripts[@]}"; do
        log "Applying ${script}"
        otb_exec /opt/opentenbase/bin/psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "${OTB_PORT}" \
            -U opentenbase -d demo -f "${script}"
    done

    touch "${marker}"
    chown opentenbase:opentenbase "${marker}"
    mark_initialized
}

shutdown() {
    trap - TERM INT
    log "Stopping OpenTenBase"
    su opentenbase -s /bin/bash -c \
        "env LD_LIBRARY_PATH='${OTB_INSTALL_HOME}/lib' '${OTB_INSTALL_HOME}/bin/opentenbase_ctl' stop -c '${OTB_HOME}/config.ini'" || true
    pkill -x sshd || true
    exit 0
}

monitor() {
    trap shutdown TERM INT

    log "Connection example:"
    log "  psql -h 127.0.0.1 -p ${OTB_PORT} -U opentenbase -d demo"
    log "  docker compose exec opentenbase psql -h 127.0.0.1 -p ${OTB_PORT} -U opentenbase -d demo"

    while true; do
        sleep 30
        if ! otb_exec /opt/opentenbase/bin/pg_isready -q -h 127.0.0.1 -p "${OTB_PORT}" -U opentenbase -d postgres; then
            log "OpenTenBase is no longer accepting connections"
            exit 1
        fi
    done
}

require_package
prepare_directories
require_commands
prepare_ssh
verify_scp
write_config
install_cluster
start_cluster
wait_for_database
run_init_scripts
monitor
