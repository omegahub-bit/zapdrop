# ZapDrop

Envie arquivos de um aparelho para outro, direto pelo navegador.

- [ZapDrop no Mural JP](https://muraljp.com/zapdrop)
- [Guia em português, japonês, espanhol e inglês](https://muraljp.com/zapdrop#guia)
- [PairDrop original](https://github.com/schlagmichdoch/PairDrop)

ZapDrop é um fork do PairDrop, distribuído sob a [GPL-3.0](LICENSE). A documentação original está em [docs/](docs/).

## Desenvolvimento

Use uma versão LTS do Node.js compatível com Wrangler, instale as dependências com `npm ci` e execute `npm start` para usar o servidor Node local em `http://localhost:3000`. Para executar o Worker e os arquivos públicos juntos, use `npx wrangler dev`.

## Implantação

O Worker entrega a interface e hospeda a sinalização via WebSocket em um Durable Object. Use `npx wrangler deploy` a partir da raiz do repositório. O Worker usa o domínio da instância para sinalização. A página do Mural JP incorpora a interface em uma origem separada.

## Transferência e privacidade

Arquivos e textos passam pelo canal de dados WebRTC. A sinalização troca as informações necessárias para estabelecer a conexão entre os aparelhos. A configuração publicada desabilita o fallback de transferência pelo WebSocket. O servidor reserva o código da sala por três minutos depois da última desconexão e renova a reserva enquanto a sala estiver ativa. O Cloudflare guarda essa reserva e a chave de assinatura da identidade, para que uma reinicialização breve preserve a sala e o nome do aparelho.

O STUN do Google auxilia a descoberta de rotas de rede. Se os aparelhos estiverem em redes que bloqueiam conexões diretas, a transferência pode falhar. Use a mesma rede quando isso ocorrer. Um código de sala permite que quem o conhece entre na sala enquanto ela estiver aberta.

A revisão incluiu validação da origem do WebSocket, limites de conexão e de mensagens, verificação de participação na sala, tratamento de nomes como texto, validação dos metadados dos arquivos e uma política de segurança de conteúdo para a interface. A conexão WebRTC cifra os dados em trânsito. Ela não substitui a identificação da outra pessoa. Confirme o aparelho de destino antes de enviar arquivos.

## Diagnóstico da sinalização

Os logs do Worker podem mostrar a inicialização da instância, a abertura e o fechamento do WebSocket e os códigos de fechamento. O registro de invocações HTTP fica desativado. O app não inclui IPs, códigos de sala, identificadores ou tokens nos eventos de diagnóstico.
