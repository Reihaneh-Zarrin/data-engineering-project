FROM spark:4.2.0-python3

USER root

COPY . /opt/starrocks/be/
RUN echo "mem_limit = 1536M" >> /opt/starrocks/be/conf/be.conf

ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
ENV LD_LIBRARY_PATH="/opt/java/openjdk/lib/server"

WORKDIR /opt/starrocks/be

EXPOSE 8040 9050 9060 8060

CMD ["/opt/starrocks/be/bin/start_be.sh"]
