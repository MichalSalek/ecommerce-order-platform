{{- define "data.rf" -}}
{{- min 3 .Values.kafka.replicas -}}
{{- end -}}

{{- define "data.minIsr" -}}
{{- if ge (int .Values.kafka.replicas) 3 }}2{{ else }}1{{ end -}}
{{- end -}}
