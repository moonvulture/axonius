# Axonius Elastic Integration

[![Pipeline Status](https://gitlab.com/superlab.win/axonius/badges/main/pipeline.svg)](https://gitlab.com/superlab.win/axonius/-/pipelines)
![Python Version](https://img.shields.io/badge/python-3.11-blue)
![Docs](https://img.shields.io/badge/docs-auto--generated-success)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

## Dev server
### Generate keys
``` bash
ssh-keygen -t ecdsa -b 521 -C "gitlab-deploy" -f ~/.ssh/gitlab-deploy-ecdsa
```
### add pub key to authorized_keys on remote server
```bash
ssh-copy-id -i ~/.ssh/gitlab-deploy-ecdsa.pub user@remote-server
```

## Gitlab
### Add CI/CD variables

Go to Settings → CI/CD → Variables, and add the following:
	•	SSH_PRIVATE_KEY → (paste contents of gitlab-deploy-ecdsa private key)
(Set to Masked and Protected)
	•	SSH_USER → user
	•	DEPLOYMENT_SERVER → remote-server
	•	ELASTIC_USER, ELASTIC_PASSWORD, AXONIUS_KEY, AXONIUS_SECRET, etc.


## Remote Server
### Set up cron job
```
crontab -e
```
``` bash
0 * * * * podman run --rm --env-file /opt/axonius-sync/secrets.env my-registry/axonius-elastic-sync:latest
```

## Development Server
``` bash
git add .
git commit -m "new sync logic"
git push origin main
```