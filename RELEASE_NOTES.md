Release Notes - v27.01.001

Abaixo estão as notas de atualização para a versão v27.01.001. Esta versão foca na integração com o Nginx Proxy Manager (NPM), introduzindo novas rotas e rotinas para expor e gerenciar hosts de proxy e renovações de certificados com cobertura completa de testes. Adicionalmente, foram aplicadas manutenções de esteira para controle de versão e refinamento de build da aplicação.

## 🚀 Features
* **NPM Proxy Integration:** Implementação da funcionalidade para expor e gerenciar os proxy-hosts do Nginx Proxy Manager (NPM) através da nova classe `NpmCertRenewer`, integrando novos endpoints no `app.py`, gerenciamento de dependências e testes automatizados unitários dedicados. A motivação técnica foi centralizar e automatizar a consulta e ciclo de vida dos certificados e roteamentos gerenciados pelo NPM, trazendo maior visibilidade operacional, desacoplamento e garantindo a resiliência do ecossistema de proxies e SSL (`NpmCertRenewer.py`).
  * *Commit: `649ccbd` | Autor: @krlsedu*

## 🐛 Fixes
*(Nenhuma alteração desta categoria nesta versão)*

## 🔧 Chore
* **CI/CD & Versionamento:** Atualização dos metadados de versão e disparo manual de build de pipeline, alinhando as marcações de versionamento interno e o histórico de documentação do projeto. A mudança teve como objetivo manter a rastreabilidade da esteira de deploy e sincronizar os artefatos gerados pelo processo de integração contínua (`version.txt`).
  * *Commit: `f203a00` | Autor: @krlsedu*