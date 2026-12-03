{{- define "postgres.password" -}}
{{- /* A password is generated once and kept across upgrades (lookup finds the Secret that exists). */ -}}
{{- $existing := lookup "v1" "Secret" .root.Release.Namespace "postgres-credentials" -}}
{{- if and $existing (hasKey $existing.data .key) -}}
{{- index $existing.data .key | b64dec -}}
{{- else -}}
{{- randAlphaNum 24 -}}
{{- end -}}
{{- end -}}
