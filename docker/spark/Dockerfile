FROM apache/spark:3.5.3

USER root

# ---- system deps ----
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl bzip2 \
    && rm -rf /var/lib/apt/lists/*

# ---- install micromamba (match CPU arch) ----
# linux-64 for x86_64, linux-aarch64 for arm64
RUN set -eux; \
    ARCH="$(uname -m)"; \
    if [ "$ARCH" = "x86_64" ]; then MAMBA_PLATFORM="linux-64"; \
    elif [ "$ARCH" = "aarch64" ] || [ "$ARCH" = "arm64" ]; then MAMBA_PLATFORM="linux-aarch64"; \
    else echo "Unsupported arch: $ARCH" >&2; exit 1; \
    fi; \
    curl -Ls "https://micro.mamba.pm/api/micromamba/${MAMBA_PLATFORM}/latest" \
    | tar -xvj -C /usr/local/bin --strip-components=1 bin/micromamba; \
    chmod +x /usr/local/bin/micromamba

# ---- create a dedicated Python env (Python 3.10) ----
ENV MAMBA_ROOT_PREFIX=/opt/mamba
RUN micromamba create -y -n py310 -c conda-forge python=3.10 pip \
    && micromamba clean -a -y

# ---- install python packages into that env ----
# Spark version is 3.5.3 -> match pyspark==3.5.3
# NumPy 2.x is required if your joblib/pickle references numpy._core
RUN /opt/mamba/envs/py310/bin/python -m pip install --no-cache-dir -U pip setuptools wheel \
    && /opt/mamba/envs/py310/bin/python -m pip install --no-cache-dir \
    pyspark==3.5.3 \
    numpy==2.1.3 \
    pandas==2.2.3 \
    pyarrow==16.1.0 \
    scipy==1.13.1 \
    joblib==1.4.2 \
    scikit-learn==1.6.1 \
    sqlalchemy==2.0.36 \
    pymysql==1.1.1


# ---- Spark should use the new Python for driver & executors ----
ENV PYSPARK_PYTHON=/opt/mamba/envs/py310/bin/python
ENV PYSPARK_DRIVER_PYTHON=/opt/mamba/envs/py310/bin/python

# ---- model path ----
ENV MODEL_PATH="/opt/toxicity_tfidf_softlabel_lr_v2.joblib"
COPY toxicity_tfidf_softlabel_lr_v2.joblib /opt/

# Ensure spark user can read the env + model
RUN mkdir -p /opt/spark-apps/checkpoints \
    && chown -R spark:spark /opt/mamba /opt/toxicity_tfidf_softlabel_lr_v2.joblib /opt/spark-apps

USER spark
