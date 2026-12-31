{{- define "lake-sqs.name" -}}
{{- printf "sqs-%s" .Release.Name -}}
{{- end -}}

{{- define "lake-sqs.selector" -}}
app.kubernetes.io/name: lake-sqs
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}
