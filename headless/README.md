# ZapFast Headless

Um processo mantém um aparelho vinculado ao WhatsApp. O servidor HTTP, os clientes MCP por stdio e o entregador de webhooks usam a mesma sessão. Funciona sem janela, servidor gráfico ou chaveiro do desktop.

Para criar um chatbot, consulte o [exemplo executável em Python](examples/chatbot.py), o [guia de integração](#chatbot-via-http) e o [contrato OpenAPI 3.1](openapi.json). O bot precisa apenas da API HTTP.

O aparelho vinculado confirma a entrega das mensagens recebidas mesmo com o aplicativo do telefone fechado. A confirmação de entrega corresponde ao segundo tique cinza. O serviço mantém a presença manual e não envia confirmações de leitura ao consultar a API ou o MCP.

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

No WhatsApp do telefone, abra **Aparelhos conectados → Conectar um aparelho**. Escaneie o código no terminal. O comando aguarda o QR enquanto a sessão estiver em pareamento e exibe um código por execução. Se expirar, execute `qr` novamente. A API também oferece SVG. Mantenha o QR privado e fora dos logs.

Após reiniciar, execute somente `serve`. O daemon trata SIGINT e SIGTERM. Para refazer o vínculo da mesma conta após um logout pelo celular, pare o daemon, rode `zapfast-headless relink` e inicie `serve` novamente. O comando move a base de sessão e seus arquivos auxiliares para uma pasta de backup. Ele preserva o histórico e o vínculo do diretório com a identidade da conta. Para revogar um dispositivo, use o próprio telefone.

### Configuração

| Variável | Uso |
|---|---|
| `ZAPFAST_DIR` | Diretório privado, por padrão `$HOME/.zapfast-headless`. Use um diretório e uma porta por conta. |
| `ZAPFAST_PORT` | Porta HTTP em `127.0.0.1`, padrão `8787`. |
| `ZAPFAST_TOKEN` | Substitui o token automático para o daemon, QR e MCP. Use pelo menos 32 caracteres ASCII visíveis aleatórios. |
| `ZAPFAST_WEBHOOK_URL` | Um receptor HTTPS ou HTTP em `127.0.0.1` ou `[::1]`. |
| `ZAPFAST_WEBHOOK_SECRET` | Segredo de assinatura, com a mesma regra de tamanho do token e valor independente. |

`init` exige uma pasta vazia e cria `token`, `archive.key` e `session.key`. O SQLCipher protege `headless.db` (histórico, envios e fila) e `session.db` (estado do protocolo) com chaves distintas. As chaves ficam no mesmo diretório para inicialização autônoma. Quem copiar a pasta inteira poderá ler os dados e acessar a sessão. Em Unix, mantenha permissão 0700 no diretório. No Windows, restrinja a ACL ao usuário do serviço. Proteja backups e evite diretórios sincronizados. Não reutilize o diretório do desktop.

O servidor exige o token em todas as rotas, bloqueia requisições de navegador com `Origin` e não segue redirecionamentos em seus clientes HTTP. Use um computador confiável. O token dá acesso integral, inclusive a envio e QR. O MCP e o comando QR confiam no processo que atende a porta local. Evite máquinas compartilhadas com usuários não confiáveis.

## API HTTP

O endereço padrão é `http://127.0.0.1:8787/v1`. Envie `Authorization: Bearer <token>` em toda requisição. A especificação [openapi.json](openapi.json) também está disponível em `GET /v1/openapi.json`. Ao importar o arquivo em um cliente HTTP, configure a origem do servidor com a porta do daemon, sem duplicar `/v1`.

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
| `GET /v1/openapi.json` | Contrato da API e dos eventos enviados por webhook. |
| `GET /v1/status` | `state`, `me`, `qr_available`, `send_enabled`, caminho `openapi`, estado e cursor de `monitoring` e contadores de `webhook`. |
| `GET /v1/qr` | SVG em memória. Aceita `format=terminal`. Retorna 409 quando não há código válido. |
| `GET /v1/chats` | `chats` com `chat`, `name` e `timestamp`. Filtro opcional `q`. |
| `GET /v1/messages` | `messages` da conversa `chat` ou busca por `q`. É preciso informar pelo menos um dos dois. |
| `GET /v1/images` | Imagem em bytes. Exige `chat` e `id` da mensagem. Aceita `sender` e `from_me` para distinguir autores e direções. |
| `GET /v1/events` | Aguarda mensagens novas. Aceita `chat`, `cursor`, `timeout_seconds`, `include_sent` e `limit`. |
| `POST /v1/messages` | Envia texto. Exige JSON com `chat`, `text` e `request_id`. |
| `GET /v1/sends` | Consulta `id` e `status` de um envio por `request_id`, inclusive durante uma desconexão. |

Leituras de conteúdo e novos envios só funcionam em `connected`, após confirmar a identidade e sincronizar os bloqueios. `syncing` indica que essa verificação está pendente. O histórico pode continuar chegando depois. As listas vêm das mensagens mais recentes para as mais antigas. Sem `limit`, a resposta inclui todos os resultados. Para arquivos grandes, use `limit` positivo e `offset` a partir de 0 para controlar o uso de memória. Timestamps em segundos Unix. A pesquisa usa correspondência literal e ignora diferenças de caixa em ASCII.

Para enviar, defina `DESTINO` com o JID de uma conversa autorizada. Verifique o destinatário antes de executar.

```bash
: "${DESTINO:?Defina o JID autorizado}"
REQUEST_ID="$(openssl rand -hex 16)"
zapfast_api messages --json "$(jq -n --arg chat "$DESTINO" --arg key "$REQUEST_ID" \
  '{chat:$chat, text:"Teste de integração", request_id:$key}')"
```

Aceita JIDs individuais `@s.whatsapp.net`, `@lid`, grupos `@g.us` e números com DDI, sem pontuação, com `+` opcional. Ao enviar para um número digitado, consulta o registro no WhatsApp. O texto e o identificador de requisição precisam ter conteúdo e não podem conter o caractere NUL. O tamanho aceito pelo WhatsApp e pelos clientes HTTP ou MCP depende deles.

Em `list_messages` e `wait_for_messages`, um telefone com DDI também é consultado no WhatsApp. Isso cobre números brasileiros cadastrados com uma grafia diferente do nono dígito. As consultas de leitura reutilizam a confirmação por até cinco minutos na mesma conexão e retornam 502 se a consulta falhar. Um JID explícito seleciona a identidade indicada, sem consultar o registro do número. Para acompanhar uma conversa por um período longo, prefira o JID retornado por `list_chats` ou no campo `chat` da mensagem. Em URLs, codifique o sinal `+` como `%2B`.

**Guarde o mesmo request_id em todas as tentativas do mesmo envio.** A repetição com conteúdo e destinatário iguais consulta a reserva persistida sem novo disparo. Outro conteúdo para a mesma chave retorna 409. A resposta contém o ID gerado pelo protocolo, `status` e `replayed`.

| Status | Significado |
|---|---|
| `submitted` | Escrita realizada no transporte. A confirmação pode chegar depois. |
| `sent` | Aceite do servidor. O destinatário pode ainda não ter recebido ou lido. |
| `rejected` | O servidor recusou a mensagem. |
| `unknown` | Resultado incerto, inclusive após falha ou interrupção. Pode ter sido enviado. |

Para obter o último estado sem transmitir uma mensagem, consulte a reserva.

```bash
zapfast_api sends --get --data-urlencode "request_id=$REQUEST_ID"
```

Um 404 `send_not_found` indica que ainda não há reserva para essa chave. Um pedido em andamento pode estar resolvendo o destino. Se precisar repetir o POST, preserve o mesmo corpo. Um ACK perdido pode deixar o resultado pendente. Evite gerar outra chave automaticamente. Envios com chaves diferentes podem ocorrer em paralelo. O serviço retorna 400 para parâmetros inválidos, 401 para falha de autenticação, 403 para conversa indisponível, 502 para falha ao resolver o destino e 503 enquanto a sessão não estiver pronta.

## Chatbot via HTTP

O [bot de exemplo](examples/chatbot.py) usa Python 3.11+ e a biblioteca padrão. **Ao executar o exemplo você ativa respostas reais em conversas individuais e grupos.** Ele responde `pong` a `/ping` e informa formato e tamanho quando recebe uma foto com a legenda `/foto`. Ignora comandos enviados pela própria conta. Personalize `is_command` e `ZapFast.respond` para o seu bot.

Com `serve` em execução, abra outro terminal na pasta `headless` e use o mesmo `ZAPFAST_DIR` e `ZAPFAST_PORT`. Escolha um modo por instância.

| Comando | Funcionamento |
|---|---|
| `python3 examples/chatbot.py poll` | Na primeira execução, começa no cursor atual. Aguarda novas mensagens em `GET /v1/events` sem prazo nem configuração de webhook. Retoma a posição após reiniciar. |
| `python3 examples/chatbot.py webhook` | Recebe eventos em `http://127.0.0.1:9000/events`. Configure o [webhook](#webhooks) no daemon e passe o mesmo `ZAPFAST_WEBHOOK_SECRET` ao bot. Use `--port` se alterar a porta do receptor. |

O bot grava em `$ZAPFAST_DIR/chatbot.db` apenas o cursor, as posições pendentes e o estado das tentativas. Se só tiver acesso ao token, forneça um caminho local gravável com `--state /caminho/bot.db`. Use um arquivo por conta e bot. Se criar vários bots na mesma conta, dê a cada um um prefixo próprio de `request_id` no código.

Para implementar seu próprio consumidor, siga o fluxo abaixo.

1. Consulte `GET /v1/status`. O campo `send_enabled` indica a permissão de envio. Aguarde `state=connected` para enviar e consultar conteúdo.
2. Leia `messages` de `GET /v1/events` ou `data` de um webhook assinado `message.received`. Ignore `from_me=true`. O campo `chat` identifica a conversa de destino. Em grupos, `sender` identifica o participante.
3. Persista as tarefas antes de avançar o cursor ou devolver HTTP 2xx. Cada mensagem ao vivo recebe um `event_cursor` na base da conta, compartilhado por histórico, eventos e novos webhooks. Importações antigas podem não ter esse campo. Os webhooks enfileirados antes desta atualização preservam o corpo original e o exemplo avisa quando ignora um evento sem cursor.
4. Antes de responder, o exemplo relê a mensagem em `/v1/events` com `cursor=event_cursor-1`, `limit=1` e `timeout_seconds=0`. Se a posição retornada for outra, a mensagem original está indisponível. Para fotos, aplique `image.arguments` como parâmetros de `GET /v1/images`. O exemplo recoloca falhas transitórias e HTTP 202 na fila.
5. Envie a resposta por `POST /v1/messages`, usando a conversa original e um `request_id` estável por resposta. O exemplo usa o prefixo do bot e o `event_cursor`. Consulte `GET /v1/sends` após falhas de conexão. Se o seu bot gerar várias respostas para a mesma mensagem, inclua também o índice da resposta na chave.

## Monitoramento em tempo real

O monitoramento local fica habilitado por padrão. `monitoring.active` indica que a sessão está pronta. O daemon guarda mensagens novas mesmo sem um agente aberto. `webhook.enabled` indica apenas se existe um destino HTTP configurado para receber os eventos.

Na API, leia `monitoring.cursor` em `/v1/status` ao começar. No MCP, use `get_status` e depois `wait_for_messages`. **Omita `timeout_seconds` para esperar até chegar uma mensagem, sem prazo no ZapFast.** O cancelamento do cliente ou a queda da sessão interrompe a espera. Sem cursor, a espera começa no momento da consulta. Para ler desde o início do registro de eventos ao vivo, use `cursor=0`. Mensagens importadas do histórico ficam fora desse fluxo.

```bash
cursor="$(zapfast_api status | jq -r .monitoring.cursor)"
zapfast_api "events?cursor=$cursor"
```

Guarde o `cursor` da resposta depois de processar `messages`, em ordem de chegada. Passe esse valor na chamada seguinte, inclusive após uma resposta vazia. Quando `has_more` for verdadeiro, a próxima página já está disponível. Se houver erro de conexão ou 503, retome com o último cursor processado. Um 409 `cursor_ahead` indica um cursor incompatível com a base atual. Confira a conta e o perfil antes de definir uma nova posição.

Cada consumidor deve manter um cursor por conta e filtro. O padrão inclui apenas recebidas. Use `include_sent=true` para incluir envios. O campo `chat` restringe a uma conversa. Os parâmetros `limit` e `timeout_seconds` são opcionais. Um prazo positivo define os segundos de espera. Zero consulta os eventos já disponíveis sem aguardar novos. A consulta ao registro de um telefone ainda pode levar algum tempo. Uma identidade do WhatsApp ainda sem associação com o número de telefone pode ficar de fora do filtro por número. Nesse caso, use o JID atual da conversa e confira `list_messages` quando a associação mudar. Mensagens excluídas ou ocultas saem também do monitoramento.

## Acesso a imagens

Para ver uma foto no MCP, localize a mensagem com `list_messages` ou `wait_for_messages`. A resposta inclui `image_access` e cada foto traz `image.tool` e `image.arguments`. Passe o objeto `image.arguments` diretamente a `get_image`. Ele identifica a mensagem por `chat`, `id`, `from_me` e, quando disponível, `sender`. O resultado contém um bloco MCP do tipo `image`, que exige um cliente e um modelo com suporte a imagens.

No Codex com `functions.exec`, o exemplo abaixo abre a foto mais recente entre as dez últimas mensagens da conversa escolhida. Substitua o JID de exemplo pelo da conversa.

```js
const pagina = await tools.mcp__zapfast__list_messages({chat: "12025550123@s.whatsapp.net", limit: 10})
const mensagem = pagina.structuredContent?.messages?.find(m => m.kind === "image")
if (mensagem?.image) {
  const foto = await tools.mcp__zapfast__get_image(mensagem.image.arguments)
  if (foto.content[0]?.type === "image") image(foto.content[0])
  else text(foto.structuredContent ?? foto.content)
}
```

Na API, `image.method` é `GET` e `image.endpoint` é `/v1/images`. Use esses parâmetros na origem configurada do ZapFast. Ao serializar `image.arguments` como query string, escreva booleanos como `true` ou `false`. Em caso de sucesso, o servidor devolve HTTP 200 com `Content-Type` da imagem (JPEG, PNG, WebP ou GIF). A rota atende fotos, figurinhas e documentos identificados como imagem. Nos webhooks, a mesma referência fica em `data.image`. Listas, eventos e webhooks omitem os bytes, a chave de mídia e o endereço do arquivo no WhatsApp.

Na primeira consulta, o serviço baixa e verifica o arquivo e o guarda no banco local criptografado junto da mensagem. A exclusão sincronizada da mensagem remove também a cópia em cache. Conversas trancadas ou temporárias conhecidas e mídias de visualização única ficam indisponíveis.

Para fotos e figurinhas anteriores à atualização, o serviço pode solicitar os dados ausentes ao celular vinculado. Se receber `image_sync_pending` (HTTP 202), aguarde a sincronização e tente novamente. O serviço também pode solicitar ao celular a renovação de um link expirado. A recuperação depende da disponibilidade do arquivo no WhatsApp ou no aparelho. Documentos antigos sem metadados de mídia dependem de uma nova sincronização do histórico.

## MCP por stdio

Inicie `serve` antes do cliente MCP. Cada cliente abre um subprocesso leve com `mcp`. Por padrão, estão disponíveis `get_status`, `list_chats`, `list_messages`, `get_image`, `wait_for_messages` e `send_text`. A ferramenta `get_status` informa `send_enabled`. O QR fica reservado à CLI e à API.

**Ao atualizar**, a configuração antiga com apenas `mcp` passa a permitir envio. Para expor apenas leitura e monitoramento, use `mcp --read-only`. A opção antiga `--allow-send` continua aceita. Reinicie o daemon e reconecte os clientes após atualizar o executável. A migração do banco é automática e exige esta versão ou superior para reabrir o arquivo.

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
args = ["mcp"]
tool_timeout_sec = 4294967295
```

O [cliente MCP do Codex](https://github.com/openai/codex/blob/main/codex-rs/codex-mcp/src/connection_manager.rs) aplica seu próprio prazo por chamada. O valor acima equivale a cerca de 136 anos e afeta apenas este servidor. O ZapFast não exige essa configuração para clientes sem prazo próprio.

Use o mesmo diretório e porta do daemon. Se o cliente executar com outro usuário, forneça apenas o token e a porta via ambiente. Não compartilhe as chaves dos bancos. O modo de leitura restringe as ferramentas oferecidas pelo servidor MCP. Um agente que também tenha acesso ao shell e aos segredos do usuário pode usar a API diretamente.

### Avisos para o agente

Clientes que aceitam assinaturas podem ler e assinar `zapfast://inbox` com `resources/subscribe`. Ao receber `notifications/resources/updated`, consulte `wait_for_messages` com o último cursor processado. O aviso sinaliza atividade recebida sem incluir texto, nome ou telefone. Ao reconectar, retome do cursor salvo.

O servidor também anuncia o canal experimental do [Claude Code](https://code.claude.com/docs/en/channels-reference). Para testar o canal local em uma sessão interativa, salve a configuração JSON acima com o caminho correto e execute o comando a seguir. A opção de desenvolvimento libera esse servidor local da lista de canais aprovados pelo cliente. Confira o executável antes de aceitar.

```bash
claude --mcp-config /caminho/zapfast-mcp.json --dangerously-load-development-channels server:zapfast
```

Os avisos sinalizam atividade na conta. O agente deve consultar apenas a conversa solicitada, com o próprio cursor salvo e `timeout_seconds=0`. Use o valor de `start_cursor` do aviso apenas se ainda não houver cursor. Em clientes sem avisos, o agente pode manter `wait_for_messages` aberto sem prazo e iniciar a próxima espera depois de tratar a mensagem recebida. O cliente controla se uma notificação pode iniciar um turno. O daemon não gera respostas automáticas.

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
    "event_cursor": 42,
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

Elimine duplicatas pelo `id` do evento em armazenamento persistente e responda 2xx após gravar. Uma tentativa HTTP sem resposta é interrompida após 8 segundos para liberar a fila. Após falhas, o entregador tenta novamente após 1, 5, 30, 120 e 600 segundos e depois a cada hora, sem limite de tentativas. Cada tentativa usa um timestamp de assinatura novo. A entrega pode repetir ou mudar de ordem. Itens já marcados como `failed` por versões antigas permanecem inativos. Ao alterar a URL, a fila do endereço anterior fica inativa até restaurá-lo. Os contadores ficam em `/v1/status`. Remova as duas variáveis para desativar novas entregas. Os itens antigos permanecem no banco.

## Escopo e limites

- Uma conta por processo. Arquivo local independente, com a parcela de histórico que o telefone sincronizar. Chunks ausentes ou interrompidos podem não ser recuperados. O armazenamento local e a fila não têm expurgo periódico automático.
- Texto em conversas individuais e grupos. As listas mostram o tipo e a legenda disponível das mídias. O download atende imagens nos formatos descritos acima. Esta versão não oferece envio de arquivos, chamadas ou download de áudio e vídeo.
- A camada oculta conversas trancadas e temporárias conhecidas, ignora mídia de visualização única e trata exclusões locais sincronizadas. A proteção depende dos eventos e mapeamentos entregues pelo protocolo. Não há espelhamento integral de edições, revogações e mudanças feitas no celular. Webhooks entregues não podem ser recolhidos.
- A captura de mensagens criptografadas usa o mecanismo de persistência antes da confirmação do SDK. A fila é gravada na mesma transação. Recuperações e históricos têm garantias diferentes. Não dependa da API como cópia integral do aparelho.

## Atualizar o fork

O [fluxo Sync ZapFast upstream](https://github.com/cnmoro/zapfast-headless/actions/workflows/sync-upstream.yml) confere a `main` de [crmne/zapfast](https://github.com/crmne/zapfast) a cada três dias, às 07h23 UTC (04h23 de Brasília). A contagem recomeça no dia 1º de cada mês, totalizando 10 ou 11 verificações mensais. Ele roda no GitHub e usa o token temporário do repositório. A conta do WhatsApp, um agente de IA e a máquina que executa o serviço podem ficar desligados.

Para verificar agora, abra **Actions → Sync ZapFast upstream → Run workflow** na `main`. Mantenha **Validar sem publicar** marcado para simular. Desmarque para permitir a publicação após os testes. O [agendamento do GitHub](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule) pode atrasar e, em repositórios públicos, fica desativado após 60 dias sem atividade. Nesse caso, reative o fluxo em Actions.

### Como a integração funciona

- [upstream.rev](upstream.rev) guarda o último commit oficial importado. Quando a revisão é a mesma, a execução termina sem gerar outro commit. Use esse arquivo para conferir a versão. O contador de commits atrás no GitHub pode continuar crescendo porque o fork integra as diferenças em um commit linear por atualização.
- [sync_upstream.py](sync_upstream.py) aplica a diferença desde essa revisão com uma mesclagem de três vias. Preserva as mudanças do fork e reserva `headless/` para a extensão. Mudanças em `.github/workflows/` do oficial ficam fora da importação e aparecem como aviso no resumo da execução. Revise-as separadamente antes de mudar rotinas do fork.
- Se mudar a revisão de `whatsapp-rust`, o fluxo confere a origem, atualiza o manifesto da extensão e resolve seu `Cargo.lock`. O job de leitura executa a política de dependências, formatação, Clippy, testes do headless, integração do bot e documentação.
- O job com permissão de escrita reconstrói a alteração em outra cópia, confere o identificador da árvore testada e publica por fast-forward na `main` do fork. O processo não reescreve o histórico. Se o oficial ou o fork avançar durante os testes, a execução seguinte parte da versão atual.
- Um conflito, mudança na origem do protocolo ou falha de teste interrompe a publicação. Consulte os logs da execução em Actions. A próxima verificação tenta novamente a partir da última importação concluída.

### Atualizar uma instalação

A sincronização publica o código no GitHub. A instalação em uso continua no mesmo binário até o operador atualizar o serviço. Em um checkout limpo que acompanha `origin/main`, execute na raiz do repositório.

```bash
git pull --ff-only origin main
cd headless
python3 protocol.py
cargo build --release --locked
```

Reinicie o daemon no mesmo perfil e reconecte os clientes MCP ao novo executável. Preserve a pasta da conta.

### Resolver conflitos e validar localmente

Use um clone descartável da `main` do fork com Python 3.11+ e a ferramenta Rust indicada em `rust-toolchain.toml`. Rode `python3 headless/sync_upstream.py` na raiz. O comando altera o índice e os arquivos locais e deixa a publicação a cargo do operador. Em conflito, confira `git status`, resolva os arquivos e registre a revisão exata consultada com `git rev-parse FETCH_HEAD > headless/upstream.rev`. Confirme que o resultado contém todas as mudanças dessa revisão antes de avançar o marcador. Confira o protocolo e rode as validações antes de publicar.

```bash
python3 -I headless/tests/test_sync.py
python3 .github/scripts/check-dependency-sources.py
python3 headless/protocol.py --sync
cd headless
cargo check
python3 protocol.py
cargo fmt --all --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
RUSTDOCFLAGS='-D warnings' cargo doc --locked --all-features --no-deps
```

Para testar o pareamento de verdade sem vincular uma conta, use `cargo test --locked --bin zapfast-headless tests::live_pairing_qr -- --ignored --exact`. O teste usa um perfil temporário e verifica se o QR pode ser codificado sem imprimi-lo.
