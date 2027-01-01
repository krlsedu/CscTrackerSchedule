Release Notes - v27.53.001

Abaixo estão as notas de atualização para a versão v27.53.001. Esta versão introduz a integração e exposição dos proxy hosts gerenciados pelo Nginx Proxy Manager (NPM), viabilizando uma gestão centralizada e automatizada dos certificados e rotas cadastradas. A entrega inclui o novo módulo NpmCertRenewer com cobertura de testes unitários dedicada, além de melhorias no empacotamento da aplicação e atualização de dependências.

## 🚀 Features
* **NPM Integration / Cert Renewer:** Implementação do módulo `NpmCertRenewer` e inclusão de endpoints no `app.py` para consultar e expor os proxy hosts configurados no Nginx Proxy Manager (NPM). A alteração atende à demanda de rastreamento e renovação centralizada de certificados SSL/TLS, permitindo que a aplicação mapeie ativamente os domínios atendidos pelo proxy reverso e identifique anomalias ou vencimentos de forma programática. O impacto prático é uma operação mais resiliente e observável, minimizando riscos de indisponibilidade por expiração de certificados e simplificando a comunicação entre o orquestrador e a API do NPM (`NpmCertRenewer.py`).
  * *Commit: `649ccbd` | Autor: @krlsedu*

## 🐛 Fixes
*(Nenhuma alteração desta categoria nesta versão)*

## 🔧 Chore
*(Nenhuma alteração desta categoria nesta versão)*