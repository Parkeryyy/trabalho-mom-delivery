# Sistema de Delivery com Middleware Orientado a Mensagens (MOM)

Aplicação desenvolvida em **Python** com **RabbitMQ** (`pika`) para demonstrar na prática o uso de **Filas de Mensagens (Message Queue)** no modelo ponto a ponto.

## 1. Estudo de Caso — Delivery
No cenário de delivery, novos pedidos entram continuamente (por exemplo, via API, painel de vendas ou terminal) e precisam ser preparados/despachados por workers disponíveis sem bloquear quem envia o pedido.

Em vez de acoplar diretamente quem recebe o pedido a um único trabalhador:
- O **produtor** (`produtor.py`) publica os pedidos na fila `fila_pedidos_delivery`.
- Múltiplos **consumidores** (`consumidor.py`, como `C1` e `C2`) consomem da mesma fila em paralelo.
- Cada pedido é entregue e processado por **apenas um consumidor**, com confirmação manual (`ACK`) após a conclusão.

## 2. Justificativa da Escolha do Paradigma
Foi escolhida a abordagem de **Fila de Mensagens (ponto a ponto)** com o broker **RabbitMQ**:
- **Distribuição de carga e concorrência:** vários consumidores podem trabalhar simultaneamente sem que dois processem o mesmo pedido, com `prefetch_count=1` evitando acúmulo excessivo em um único consumidor.
- **Desacoplamento temporal e espacial:** o produtor não precisa esperar o processamento terminar nem saber quantos consumidores estão ativos ou onde estão rodando.
- **Resiliência a falhas:** com `auto_ack=False` e fila durável (`durable=True`), se um consumidor for interrompido antes de concluir um pedido, a mensagem não confirmada retorna à fila para ser processada por outro consumidor.

## 3. Instruções de Execução

### Pré-requisitos
- **Python 3** instalado
- **Erlang/OTP** e **RabbitMQ Server** em execução (padrão em `localhost:5672`)

### Instalação das dependências
```bash
pip install -r requirements.txt