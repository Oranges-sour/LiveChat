FROM apache/spark:3.5.3

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl bzip2 \
    && rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    curl -Ls "https://micro.mamba.pm/api/micromamba/linux-aarch64/latest" \
    | tar -xvj -C /usr/local/bin --strip-components=1 bin/micromamba; \
    chmod +x /usr/local/bin/micromamba


ENV MAMBA_ROOT_PREFIX=/opt/mamba
RUN micromamba create -y -n py310 -c conda-forge python=3.10 pip \
    && micromamba clean -a -y

# ---- install python packages into that env ----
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


ENV PYSPARK_PYTHON=/opt/mamba/envs/py310/bin/python
ENV PYSPARK_DRIVER_PYTHON=/opt/mamba/envs/py310/bin/python


ENV MODEL_PATH="/opt/toxicity_tfidf_softlabel_lr_v2.joblib"
COPY toxicity_tfidf_softlabel_lr_v2.joblib /opt/


RUN mkdir -p /opt/spark-apps/checkpoints \
    && chown -R spark:spark /opt/mamba /opt/toxicity_tfidf_softlabel_lr_v2.joblib /opt/spark-apps

USER spark
