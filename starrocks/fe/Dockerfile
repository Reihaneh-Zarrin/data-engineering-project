FROM spark:4.2.0-python3

USER root

COPY . /opt/starrocks/fe/

ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

RUN sed -i 's/-Xmx8192m/-Xmx1024m/' /opt/starrocks/fe/conf/fe.conf \
    && echo 'default_replication_num = 1' >> /opt/starrocks/fe/conf/fe.conf

WORKDIR /opt/starrocks/fe

EXPOSE 8030 9020 9030 9010

CMD ["/opt/starrocks/fe/bin/start_fe.sh"]
