FROM apache/spark:3.5.3

USER root
RUN python3 -m pip install --no-cache-dir pyspark pandas numpy pyarrow joblib scikit-learn sqlalchemy pymysql

ENV MODEL_PATH="/opt/toxicity_tfidf_softlabel_lr_v2.joblib"
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

COPY toxicity_tfidf_softlabel_lr_v2.joblib /opt/

USER spark
