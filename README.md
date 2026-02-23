# Chat P2P em Java (Computação Distribuída)

Projeto de um chat descentralizado (P2P) desenvolvido em Java para a disciplina de **Computação Distribuída**.

Cada instância do programa funciona como um **peer**, podendo:
- aceitar conexões de outros peers (servidor TCP),
- conectar em outros peers (cliente TCP),
- trocar mensagens em broadcast,
- descobrir peers automaticamente na rede local (UDP broadcast),
- manter histórico da sessão.

---

## Funcionalidades

- ✅ Conexões múltiplas simultâneas
- ✅ Identificação dos usuários nas mensagens
- ✅ Broadcast para todos os peers conectados
- ✅ Histórico de mensagens da sessão (`/history`)
- ✅ Descoberta automática de peers via UDP (LAN)
- ✅ Conexão manual via comando (`/connect`)
- ✅ Encerramento seguro (`/quit`)

---

## Requisitos

- Java 17+ (ou compatível com records; se usar Java 11, adaptar `record`)
- IntelliJ IDEA (recomendado) ou terminal com `javac/java`

---

## Como executar (IntelliJ)

1. Abra o projeto no IntelliJ.
2. Abra o arquivo `P2PChat.java`.
3. Crie uma configuração de execução do tipo **Application**:
    - **Main class:** `P2PChat`
    - **Allow multiple instances:** ✅ (marcar)
4. Rode múltiplas instâncias ao mesmo tempo.

### Exemplo de teste
- Peer 1: `Camila` na porta `6001`
- Peer 2: `Italo` na porta `6002`
- Peer 3: `Carol` na porta `6003`

---

## Como executar (Terminal)

Compile:
```bash
javac P2PChat.java