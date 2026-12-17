# ZapFast Headless

Um processo mantém um aparelho vinculado ao WhatsApp. O servidor HTTP, os clientes MCP por stdio e o entregador de webhooks usam a mesma sessão. Funciona sem janela, servidor gráfico ou chaveiro do desktop.

Esta é uma extensão independente do fork. Reutiliza diretamente o [transporte](../src/transport.rs) e o [monitor de conexão](../src/backend/worker/link_watch.rs) do ZapFast. O adaptador em [whatsapp.rs](src/whatsapp.rs) usa a mesma revisão de `whatsapp-rust` do desktop. A camada tem armazenamento, projeção de eventos e ciclo de vida próprios. Mudanças internas no Worker do desktop, inclusive correções de interpretação das mensagens, precisam de avaliação separada.

Este cliente usa um protocolo não oficial. Há risco de restrição da conta. Use uma conta de teste e envie mensagens apenas com autorização. Trate conteúdo de chats, nomes e legendas como dados não confiáveis.

## Início rápido

A partir da raiz do repositório, com rustup, compilador C/C++, CMake, Perl e pkg-config instalados, execute os comandos abaixo. O Cargo usa a versão em `rust-toolchain.toml`.

```bash
cd headless
cargo build --release --locked
./target/release/zapfast-headless init
./target/release/zapfast-headless serve
```

Em outro terminal na pasta `headless`, execute o comando de pareamento.

```bash
./target/release/zapfast-headless qr
```

No WhatsApp do telefone, abra **Aparelhos conectados → Conectar um aparelho**. Escaneie o código no terminal. O comando aguarda até 30 segundos por um QR e mostra um único código. Se expirar, execute `qr` novamente. A API também oferece SVG. Mantenha o QR privado e fora dos logs.

Após reiniciar, execute somente `serve`. O daemon trata SIGINT e SIGTERM. Para refazer o vínculo da mesma conta após um logout pelo celular, pare o daemon, rode `zapfast-headless relink` e inicie `serve` novamente. O comando move a base de sessão e seus arquivos auxiliares para uma pasta de backup. Ele preserva o histórico e o vínculo do diretório com a identidade da conta. Para revogar um dispositivo, use o próprio telefone.

### Configuração

| Variável | Uso |
|---|---|
| `ZAPFAST_DIR` | Diretório privado, por padrão `$HOME/.zapfast-headless`. Use um diretório e uma porta por conta. |
| `ZAPFAST_PORT` | Porta HTTP em `127.0.0.1`, padrão `8787`. |
| `ZAPFAST_TOKEN` | Substitui o token automático para o daemon, QR e MCP. Use 32 a 256 caracteres ASCII visíveis aleatórios. |
| `ZAPFAST_WEBHOOK_URL` | Um receptor HTTPS ou HTTP em `127.0.0.1` ou `[::1]`. |
| `ZAPFAST_WEBHOOK_SECRET` | Segredo de assinatura, com a mesma regra de tamanho do token e valor independente. |

`init` exige uma pasta vazia e cria `token`, `archive.key` e `session.key`. O SQLCipher protege `headless.db` (histórico, envios e fila) e `session.db` (estado do protocolo) com chaves distintas. As chaves ficam no mesmo diretório para inicialização autônoma. Quem copiar a pasta inteira poderá ler os dados e acessar a sessão. Em Unix, mantenha permissão 0700 no diretório. No Windows, restrinja a ACL ao usuário do serviço. Proteja backups e evite diretórios sincronizados. Não reutilize o diretório do desktop.

O servidor exige o token em todas as rotas, bloqueia requisições de navegador com `Origin` e não segue redirecionamentos em seus clientes HTTP. Use um computador confiável. O token dá acesso integral, inclusive a envio e QR. O MCP e o comando QR confiam no processo que atende a porta local. Evite máquinas compartilhadas com usuários não confiáveis.

## API HTTP

Os exemplos usam uma função para enviar o token por entrada padrão ao curl. Quando configurar `ZAPFAST_TOKEN`, use o mesmo ambiente do servidor.

```bash
zapfast_api() {
  local token="${ZAPFAST_TOKEN:-$(cat "${ZAPFAST_DIR:-$HOME/.zapfast-headless}/token")}"
  printf 'Authorization: Bearer %s\n' "$token" |
    curl --silent --show-error --fail-with-body --header @- "http://127.0.0.1:${ZAPFAST_PORT:-8787}/v1/$1" "${@:2}"
}

zapfast_api status
zapfast_api 'chats?limit=20'
zapfast_api messages --get --data-urlencode 'chat=12025550123@s.whatsapp.net'
zapfast_api messages --get --data-urlencode 'q=reunião' --data-urlencode 'limit=10'
```

| Método e rota | Resposta |
|---|---|
| `GET /v1/status` | `state`, `me`, `qr_available` e contadores de `webhook`. |
| `GET /v1/qr` | SVG em memória. Aceita `format=terminal`. Retorna 409 quando não há código válido. |
| `GET /v1/chats` | `chats` com `chat`, `name` e `timestamp`. Filtro opcional `q`. |
| `GET /v1/messages` | `messages` da conversa `chat` ou busca por `q`. É preciso informar pelo menos um dos dois. |
| `POST /v1/messages` | Envia texto. Exige JSON com `chat`, `text` e `request_id`. |

Leituras de conteúdo e novos envios só funcionam em `connected`, após confirmar a identidade e sincronizar os bloqueios. `syncing` indica que essa verificação está pendente. O histórico pode continuar chegando depois. As listas vêm das mensagens mais recentes para as mais antigas, com `limit` de 1 a 100 (padrão 30) e `offset` a partir de 0. Timestamps em segundos Unix. A pesquisa usa correspondência literal e ignora diferenças de caixa em ASCII.

Para enviar, defina `DESTINO` com o JID de uma conversa autorizada. Verifique o destinatário antes de executar.

```bash
: "${DESTINO:?Defina o JID autorizado}"
REQUEST_ID="$(openssl rand -hex 16)"
zapfast_api messages --json "$(jq -n --arg chat "$DESTINO" --arg key "$REQUEST_ID" \
  '{chat:$chat, text:"Teste de integração", request_id:$key}')"
```

Aceita JIDs individuais `@s.whatsapp.net`, `@lid`, grupos `@g.us` e números com DDI, sem pontuação, com `+` opcional. Ao enviar para um número digitado, consulta o registro no WhatsApp. O texto aceita até 16.384 bytes UTF-8. O identificador de requisição aceita 1 a 128 letras ASCII, números ou `._-`.

**Guarde o mesmo request_id em todas as tentativas do mesmo envio.** A repetição com conteúdo e destinatário iguais consulta a reserva persistida sem novo disparo. Outro conteúdo para a mesma chave retorna 409. A resposta contém o ID gerado pelo protocolo, `status` e `replayed`.

| Status | Significado |
|---|---|
| `submitted` | Escrita realizada no transporte. A confirmação pode chegar depois. |
| `sent` | Aceite do servidor. O destinatário pode ainda não ter recebido ou lido. |
| `rejected` | O servidor recusou a mensagem. |
| `unknown` | Resultado incerto, inclusive após falha ou interrupção. Pode ter sido enviado. |

Para obter o último estado, repita o POST idêntico. Um ACK perdido pode deixar o resultado pendente. Evite gerar outra chave automaticamente. Um envio por vez. O serviço retorna 429 enquanto outro envio estiver em curso, 400 para parâmetros inválidos, 401 para falha de autenticação, 403 para conversa indisponível, 502 para falha ao resolver o destino e 503 enquanto a sessão não estiver pronta.

## MCP por stdio

Inicie `serve` antes do cliente MCP. Cada cliente abre um subprocesso leve com `mcp`. O servidor expõe `get_status`, `list_chats` e `list_messages`. O QR fica reservado à CLI e à API. Para habilitar `send_text`, use explicitamente `mcp --allow-send` e configure confirmação de envio no cliente.

```json
{
  "mcpServers": {
    "zapfast": {
      "command": "/caminho/absoluto/zapfast/headless/target/release/zapfast-headless",
      "args": ["mcp"]
    }
  }
}
```

Exemplo para `~/.codex/config.toml` com leitura e envio.

```toml
[mcp_servers.zapfast]
command = "/caminho/absoluto/zapfast/headless/target/release/zapfast-headless"
args = ["mcp", "--allow-send"]
```

Use o mesmo diretório e porta do daemon. Se o cliente executar com outro usuário, forneça apenas o token e a porta via ambiente. Não compartilhe as chaves dos bancos. O modo de leitura restringe as ferramentas oferecidas pelo servidor MCP. Um agente que também tenha acesso ao shell e aos segredos do usuário pode usar a API diretamente.

## Webhooks

Configure as duas variáveis antes de iniciar `serve`. As mensagens são enviadas ao receptor configurado, inclusive seu texto. O segredo é tratado como bytes do texto literal, mesmo se parecer hexadecimal.

```bash
export ZAPFAST_WEBHOOK_URL=http://127.0.0.1:9000/events
export ZAPFAST_WEBHOOK_SECRET="$(openssl rand -hex 32)"
# Forneça o mesmo segredo ao receptor por um canal privado.
./target/release/zapfast-headless serve
```

O corpo JSON tem `id`, `type`, `timestamp` e `data`. O evento `session.status` contém apenas o estado. `message.received` e `message.sent` incluem a mensagem, inclusive envios observados em outros aparelhos vinculados. `message.rejected` inclui o chat e o ID recusado. O histórico inicial não gera eventos de mensagem.

```json
{
  "id": "identificador-estavel-do-evento",
  "type": "message.received",
  "timestamp": 1800000000,
  "data": {
    "chat": "12025550123@s.whatsapp.net",
    "id": "id-da-mensagem",
    "sender": "12025550123@s.whatsapp.net",
    "from_me": false,
    "timestamp": 1800000000,
    "kind": "text",
    "text": "Olá"
  }
}
```

Verifique a assinatura sobre o corpo bruto, antes de interpretar o JSON. Exemplo em Python para um receptor com cabeçalhos HTTP insensíveis à caixa.

```python
import hashlib, hmac, json, os, time

def verify(headers, raw_body):
    stamp = headers["X-Zapfast-Timestamp"]
    if abs(time.time() - int(stamp)) > 300:
        raise ValueError("timestamp fora da janela")
    key = os.environ["ZAPFAST_WEBHOOK_SECRET"].encode()
    signed = stamp.encode("ascii") + b"." + raw_body
    expected = "sha256=" + hmac.new(key, signed, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, headers["X-Zapfast-Signature"]):
        raise ValueError("assinatura inválida")
    event = json.loads(raw_body)
    if event["id"] != headers["X-Zapfast-Event-Id"]:
        raise ValueError("identificador divergente")
    return event
```

Elimine duplicatas pelo `id` do evento em armazenamento persistente e responda 2xx após gravar. O timeout é de 8 segundos. Falhas geram novas tentativas após 1, 5, 30, 120, 600 e 3.600 segundos. Cada tentativa usa um timestamp de assinatura novo. A entrega pode repetir ou mudar de ordem. Após a última falha o item fica em `failed`. Ao alterar a URL, a fila do endereço anterior fica inativa até restaurá-lo. Os contadores ficam em `/v1/status`. Remova as duas variáveis para desativar novas entregas. Os itens antigos permanecem no banco.

## Escopo e limites

- Uma conta por processo. Arquivo local independente, com a parcela de histórico que o telefone sincronizar. Chunks ausentes ou interrompidos podem não ser recuperados. O armazenamento local e a fila não têm expurgo periódico automático.
- Texto em conversas individuais e grupos. Imagens, vídeos, áudios, documentos e figurinhas aparecem como tipo e legenda disponível. Não há envio de arquivos, chamadas ou download de mídia nesta versão.
- A camada oculta conversas trancadas e temporárias conhecidas, ignora mídia de visualização única e trata exclusões locais sincronizadas. A proteção depende dos eventos e mapeamentos entregues pelo protocolo. Não há espelhamento integral de edições, revogações e mudanças feitas no celular. Webhooks entregues não podem ser recolhidos.
- A captura de mensagens criptografadas usa o mecanismo de persistência antes da confirmação do SDK. A fila é gravada na mesma transação. Recuperações e históricos têm garantias diferentes. Não dependa da API como cópia integral do aparelho.

## Atualizar o fork

A pasta `headless/` tem manifesto e lockfile próprios. A CI da extensão também observa os arquivos compartilhados no original. Para uma cópia local com commits ainda não publicados, rode na raiz do repositório com a árvore limpa.

```bash
git fetch upstream main
git rebase upstream/main
python3 headless/protocol.py --sync
cd headless
cargo check
python3 protocol.py
cargo fmt --all --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
RUSTDOCFLAGS='-D warnings' cargo doc --locked --all-features --no-deps
```

Em histórico já publicado, integre a atualização do upstream segundo o fluxo do fork, sem forçar um push. O script requer Python 3.11+, altera somente a revisão do protocolo e interrompe se a origem mudar. Revise o diff de `Cargo.toml` e `Cargo.lock` e as alterações do Worker original antes de publicar.

Para testar o pareamento de verdade sem vincular uma conta, use `cargo test --locked --bin zapfast-headless tests::live_pairing_qr -- --ignored --exact`. O teste usa um perfil temporário e verifica se o QR pode ser codificado sem imprimi-lo.
