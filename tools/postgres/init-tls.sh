#!/bin/sh
set -eu

mkdir -p /certs

if [ ! -s /certs/ca.crt ] || [ ! -s /certs/ca.key ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 3650 \
    -subj "/CN=Lakehouse Local PostgreSQL CA" \
    -keyout /certs/ca.key \
    -out /certs/ca.crt
fi

rm -f /certs/postgres.crt /certs/postgres.key /certs/server.crt /certs/server.key
rm -f /certs/minio.crt /certs/minio.key /certs/public.crt /certs/private.key
rm -f /certs/redis.crt /certs/redis.key /certs/airflow.crt /certs/airflow.key
rm -f /certs/grafana.crt /certs/grafana.key /certs/prometheus.crt /certs/prometheus.key
rm -f /certs/pushgateway.crt /certs/pushgateway.key /certs/spark.crt /certs/spark.key
rm -f /certs/trino.crt /certs/trino.key /certs/truststore.jks
rm -f /certs/vault.crt /certs/vault.key
rm -f /certs/cadvisor.crt /certs/cadvisor.key

generate_cert() {
  name="$1"
  cn="$2"
  cert="/certs/${name}.crt"
  key="/certs/${name}.key"
  [ -s "$cert" ] && [ -s "$key" ] && return

  config="/tmp/${name}.cnf"
  cat > "$config" <<EOF
[req]
distinguished_name = dn
req_extensions = req_ext
prompt = no

[dn]
CN = ${cn}

[req_ext]
subjectAltName = @alt_names

[alt_names]
EOF
  if [ "$name" = "minio" ]; then
    cat >> "$config" <<'EOF'
DNS.1 = minio
DNS.2 = minio1
DNS.3 = minio2
DNS.4 = minio3
DNS.5 = minio4
DNS.6 = localhost
IP.1 = 127.0.0.1
EOF
  else
    cat >> "$config" <<EOF
DNS.1 = ${cn}
DNS.2 = localhost
IP.1 = 127.0.0.1
EOF
  fi
  if [ "$name" = "spark" ]; then
    cat >> "$config" <<'EOF'
DNS.4 = spark-thrift-tls-proxy
DNS.5 = spark-history-tls-proxy
EOF
  elif [ "$name" = "vault" ]; then
    cat >> "$config" <<'EOF'
DNS.3 = vault-tls-proxy
EOF
  elif [ "$name" = "cadvisor" ]; then
    cat >> "$config" <<'EOF'
DNS.3 = cadvisor-tls-proxy
EOF
  fi
  openssl req -new -newkey rsa:2048 -nodes -sha256 \
    -config "$config" -keyout "$key" -out "/tmp/${name}.csr"
  openssl x509 -req -sha256 -days 365 \
    -in "/tmp/${name}.csr" -CA /certs/ca.crt -CAkey /certs/ca.key -CAcreateserial \
    -extfile "$config" -extensions req_ext -out "$cert"
  chmod 600 "$key"
  chmod 644 "$cert"
}

generate_cert postgres postgres "DNS.1 = postgres\nDNS.2 = localhost\nIP.1 = 127.0.0.1"
generate_cert minio minio "DNS.1 = minio\nDNS.2 = minio1\nDNS.3 = minio2\nDNS.4 = minio3\nDNS.5 = minio4\nDNS.6 = localhost\nIP.1 = 127.0.0.1"
generate_cert redis redis "DNS.1 = redis\nDNS.2 = localhost\nIP.1 = 127.0.0.1"
generate_cert airflow airflow "DNS.1 = airflow-apiserver\nDNS.2 = localhost\nIP.1 = 127.0.0.1"
generate_cert grafana grafana "DNS.1 = grafana\nDNS.2 = localhost\nIP.1 = 127.0.0.1"
generate_cert prometheus prometheus "DNS.1 = prometheus\nDNS.2 = localhost\nIP.1 = 127.0.0.1"
generate_cert pushgateway pushgateway "DNS.1 = pushgateway\nDNS.2 = localhost\nIP.1 = 127.0.0.1"
generate_cert spark spark "DNS.1 = spark-thrift-1\nDNS.2 = spark-master-1\nDNS.3 = localhost\nIP.1 = 127.0.0.1"
generate_cert trino trino "DNS.1 = trino\nDNS.2 = localhost\nIP.1 = 127.0.0.1"
generate_cert vault vault "DNS.1 = vault\nDNS.2 = localhost\nIP.1 = 127.0.0.1"
generate_cert cadvisor cadvisor "DNS.1 = cadvisor\nDNS.2 = localhost\nIP.1 = 127.0.0.1"

cp -f /certs/postgres.crt /certs/server.crt
cp -f /certs/postgres.key /certs/server.key
cp -f /certs/minio.crt /certs/public.crt
cp -f /certs/minio.key /certs/private.key
chmod 600 /certs/server.key /certs/private.key
find /certs -maxdepth 1 -name '*.key' \
  ! -name server.key ! -name private.key -exec chmod 644 {} +
chmod 644 /certs/server.crt /certs/public.crt /certs/ca.crt

rm -f /certs/truststore.jks
keytool -importcert -noprompt -alias lakehouse-ca \
  -file /certs/ca.crt -keystore /certs/truststore.jks \
  -storepass lakehouse_tls
chmod 644 /certs/truststore.jks

chown -R 70:70 /certs
