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
- name: PORT
  value: {{ .svc.port | quote }}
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
