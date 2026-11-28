{{/*
Common labels
*/}}
{{- define "lake-stream.labels" -}}
app.kubernetes.io/name: lake-stream
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Full image reference
*/}}
{{- define "lake-stream.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag }}
{{- end }}
