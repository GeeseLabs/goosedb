{{- define "goosedb.name" -}}
{{- if gt (len .Release.Name) 45 -}}
goose-{{ trunc 36 .Release.Name }}-{{ sha256sum .Release.Name | trunc 8 }}
{{- else -}}
goose-{{ .Release.Name }}
{{- end -}}
{{- end }}

{{- define "goosedb.pod" -}}
automountServiceAccountToken: false
terminationGracePeriodSeconds: 40
securityContext: {{ .Values.securityContext | toJson }}
{{- end }}

{{- define "goosedb.volumes" -}}
- name: scratch
  emptyDir: {sizeLimit: {{ .root.Values.scratchSize | quote }}}
- name: auth
  secret:
    secretName: {{ required "Set coordinator.authSecret" .root.Values.coordinator.authSecret | quote }}
    defaultMode: 0400
    items:
      - {key: cluster-token, path: cluster-token}
      {{- if .coordinator }}
      - {key: token, path: token}
      {{- end }}
{{- end }}

{{- define "goosedb.container" -}}
image: "{{ .Values.image.repository }}:{{ required "Set image.tag to a published release tag (for example: --set image.tag=v1.0.0-rc1)" .Values.image.tag }}"
imagePullPolicy: {{ .Values.image.pullPolicy }}
securityContext: {{ .Values.containerSecurityContext | toJson }}
lifecycle:
  preStop:
    exec: {command: ["/bin/sh", "-c", "sleep 5"]}
volumeMounts:
  - {name: scratch, mountPath: /scratch}
  - {name: auth, mountPath: /etc/goose-auth, readOnly: true}
{{- end }}
