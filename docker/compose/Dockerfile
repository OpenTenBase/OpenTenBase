FROM rockylinux:8

ARG OPENTENBASE_VERSION=5.0
ARG OPENTENBASE_RPM_URL=https://github.com/OpenTenBase/OpenTenBase/releases/download/v${OPENTENBASE_VERSION}/opentenbase-${OPENTENBASE_VERSION}-i.x86_64.rpm

ENV LANG=C \
    LC_ALL=C \
    OTB_VERSION=${OPENTENBASE_VERSION} \
    PATH=/usr/local/bin:/opt/opentenbase/bin:${PATH}

RUN dnf install -y epel-release \
    && dnf install -y \
        ca-certificates \
        cpio \
        curl \
        findutils \
        glibc-langpack-zh \
        gzip \
        hostname \
        iproute \
        less \
        libgcc \
        libstdc++ \
        net-tools \
        openssh-clients \
        openssh-server \
        passwd \
        procps-ng \
        psmisc \
        readline \
        rpm \
        shadow-utils \
        sshpass \
        sudo \
        tar \
        tzdata \
        util-linux \
    && dnf clean all \
    && rm -rf /var/cache/dnf

RUN mkdir -p /data \
    && useradd -m -d /data/opentenbase -s /bin/bash opentenbase \
    && echo 'opentenbase:opentenbase' | chpasswd \
    && echo 'opentenbase ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/opentenbase \
    && chmod 0440 /etc/sudoers.d/opentenbase \
    && mkdir -p /data/opentenbase/.ssh /run/sshd \
    && ssh-keygen -A \
    && ssh-keygen -q -t rsa -b 4096 -N '' -f /data/opentenbase/.ssh/id_rsa \
    && cat /data/opentenbase/.ssh/id_rsa.pub >> /data/opentenbase/.ssh/authorized_keys \
    && printf 'Host *\n    StrictHostKeyChecking no\n    UserKnownHostsFile /dev/null\n    GSSAPIAuthentication no\n    LogLevel ERROR\n' > /data/opentenbase/.ssh/config \
    && chmod 0700 /data/opentenbase/.ssh \
    && chmod 0600 /data/opentenbase/.ssh/authorized_keys /data/opentenbase/.ssh/id_rsa /data/opentenbase/.ssh/config \
    && chown -R opentenbase:opentenbase /data/opentenbase \
    && printf '\nPasswordAuthentication yes\nPubkeyAuthentication yes\nPermitRootLogin no\nGSSAPIAuthentication no\nUseDNS no\n' >> /etc/ssh/sshd_config

RUN set -eux; \
    curl -fL --retry 3 --retry-delay 5 -o /tmp/opentenbase.rpm "${OPENTENBASE_RPM_URL}"; \
    mkdir -p /tmp/opentenbase-rpm; \
    cd /tmp/opentenbase-rpm; \
    rpm2cpio /tmp/opentenbase.rpm | cpio -idm; \
    cp -a /tmp/opentenbase-rpm/usr/local/install/opentenbase /opt/opentenbase; \
    ln -sfn libpq.so.5.10 /opt/opentenbase/lib/libpq.so; \
    ln -sfn libpq.so.5.10 /opt/opentenbase/lib/libpq.so.5; \
    tar -C /opt/opentenbase -zcf "/opt/opentenbase-${OPENTENBASE_VERSION}-i.x86_64.tar.gz" .; \
    rm -rf /tmp/opentenbase.rpm /tmp/opentenbase-rpm

COPY entrypoint.sh /usr/local/bin/docker-entrypoint.sh
COPY scp-wrapper.sh /usr/local/bin/scp
RUN sed -i 's/\r$//' /usr/local/bin/docker-entrypoint.sh /usr/local/bin/scp \
    && printf '%s\n' \
        '#!/bin/sh' \
        'export LD_LIBRARY_PATH="/opt/opentenbase/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"' \
        'exec /opt/opentenbase/bin/psql "$@"' \
        > /usr/local/bin/psql \
    && printf '%s\n' \
        '#!/bin/sh' \
        'export LD_LIBRARY_PATH="/opt/opentenbase/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"' \
        'exec /opt/opentenbase/bin/pg_isready "$@"' \
        > /usr/local/bin/pg_isready \
    && printf '%s\n' \
        '#!/bin/sh' \
        'unset LD_LIBRARY_PATH' \
        'exec /usr/bin/ssh "$@"' \
        > /usr/local/bin/ssh \
    && chmod 0755 \
        /usr/local/bin/docker-entrypoint.sh \
        /usr/local/bin/psql \
        /usr/local/bin/pg_isready \
        /usr/local/bin/ssh \
        /usr/local/bin/scp

WORKDIR /data/opentenbase

EXPOSE 11000

HEALTHCHECK --interval=10s --timeout=5s --start-period=300s --retries=30 \
    CMD test -f /data/opentenbase/run/.initialized \
        && pg_isready -h 127.0.0.1 -p 11000 -U opentenbase -d postgres \
        || exit 1

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
