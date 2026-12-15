{{- define "op.labels" -}}
app.kubernetes.io/name: {{ .name }}
app.kubernetes.io/part-of: order-platform
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ .root.Chart.Name }}-{{ .root.Chart.Version }}
{{- end -}}

{{- define "op.env" -}}
- name: DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ .name }}-db-app
      key: uri
- name: KAFKA_BROKERS
  value: {{ printf "%s-kafka-bootstrap:9092" .root.Values.kafkaCluster | quote }}
- name: KAFKA_CREATE_TOPICS
  value: "false"
# The KafkaUser of the same name in the data chart; the User Operator keeps its password here.
- name: KAFKA_USERNAME
  value: {{ .name | quote }}
- name: KAFKA_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ .name }}
      key: password
- name: PORT
  value: {{ .svc.port | quote }}
{{- if .svc.redis }}
- name: REDIS_URL
  value: redis://redis:6379
- name: REDIS_PASSWORD
  valueFrom:
    secretKeyRef:
      name: redis
      key: password
{{- end }}
{{- with .root.Values.otel.endpoint }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ . | quote }}
- name: OTEL_TRACES_SAMPLER_ARG
  value: {{ $.root.Values.otel.sampleRatio | quote }}
{{- end }}
{{- range $key, $value := .svc.env }}
- name: {{ $key }}
  value: {{ $value | quote }}
{{- end }}
{{- end -}}

{{- define "op.securityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
runAsNonRoot: true
runAsUser: 1000
capabilities:
  drop: [ALL]
seccompProfile:
  type: RuntimeDefault
{{- end -}}
