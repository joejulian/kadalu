FROM python:3.11-bookworm

ARG branch="kadalu_1"

ENV GRPC_PYTHON_BUILD_EXT_COMPILER_JOBS 8
ENV DEBIAN_FRONTEND=noninteractive
ENV VIRTUAL_ENV=/kadalu
ENV PATH="$VIRTUAL_ENV/bin:/opt/sbin:/opt/bin:$PATH"

RUN apt-get update -yq && \
    apt-get install -y --no-install-recommends curl xfsprogs net-tools telnet wget e2fsprogs zlib1g-dev liburcu8 \
    sqlite3 build-essential g++ flex bison openssl libssl-dev libtirpc-dev liburcu-dev \
    libfuse-dev libuuid1 uuid-dev libacl1-dev libattr1-dev libtool automake autoconf git pkg-config \
    libffi-dev google-perftools libgoogle-perftools-dev libtcmalloc-minimal4 libgoogle-perftools4 && \
    git clone --depth 1 https://github.com/kadalu/glusterfs --branch ${branch} --single-branch glusterfs && \
    (cd glusterfs && ./autogen.sh && ./configure --prefix=/opt --disable-linux-io_uring --enable-tcmalloc --disable-mempool >/dev/null && \
    make install >/dev/null && cd ..) && \
    kubectl_version="$(curl -fsSL https://dl.k8s.io/release/stable.txt)" && \
    kubectl_arch="$(uname -m | sed 's|aarch64|arm64|; s|x86_64|amd64|; s|armv7l|arm|')" && \
    curl -fsSL "https://dl.k8s.io/release/${kubectl_version}/bin/linux/${kubectl_arch}/kubectl" -o /usr/bin/kubectl && \
    chmod +x /usr/bin/kubectl

COPY requirements/builder-requirements.txt /tmp/
RUN python3 -m venv $VIRTUAL_ENV && cd $VIRTUAL_ENV && sleep 1 && which python3 && which pip && \
    $VIRTUAL_ENV/bin/pip install -r /tmp/builder-requirements.txt --no-cache-dir && \
    grep -Po '^[\w\.-]*(?=)' /tmp/builder-requirements.txt | xargs -I pkg python3 -m pip show pkg | grep -P '^(Name|Version|Location)'

RUN sed -i "s/include-system-site-packages = false/include-system-site-packages = true/g" /kadalu/pyvenv.cfg

# Debugging, Comment the above line and
# uncomment below line
ENTRYPOINT ["tail", "-f", "/dev/null"]
