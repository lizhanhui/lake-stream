{{/*
Common labels
*/}}
{{- define "lake-stream.labels" -}}
app.kubernetes.io/name: lake-stream
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Full immutable image reference.
Defaults to Chart.appVersion when image.tag is empty; supports optional sha256 digest pinning.
*/}}
{{- define "lake-stream.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{- if .Values.image.digest -}}
{{ .Values.image.repository }}@{{ .Values.image.digest }}
{{- else -}}
{{ .Values.image.repository }}:{{ $tag }}
{{- end -}}
{{- end }}

{{/*
Secret name containing the MySQL password.
*/}}
{{- define "lake-stream.mysqlSecretName" -}}
{{- if .Values.mysql.existingSecret -}}
{{ .Values.mysql.existingSecret }}
{{- else -}}
{{ .Release.Name }}-mysql-credentials
{{- end -}}
{{- end }}
