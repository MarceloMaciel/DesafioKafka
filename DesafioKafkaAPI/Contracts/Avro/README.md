# Contrato Avro do evento `OrderCreated`

`OrderCreated.avsc` é a **fonte de verdade** do contrato. As classes em `Generated/` são geradas a partir dele: não edite à mão.

Depois de mudar o `.avsc`, regenere (na raiz do repo):

```powershell
dotnet tool restore
dotnet avrogen -s DesafioKafkaAPI/Contracts/Avro/OrderCreated.avsc DesafioKafkaAPI/Contracts/Avro/Generated
```

O avrogen cria as pastas do namespace (`Generated/DesafioKafkaAPI/Contracts/*.cs`): mova os `.cs` para `Generated/` e apague as subpastas.

O Schema Registry guarda o schema no subject `order-created-value` (estratégia padrão: nome do tópico + `-value`). Por padrão ele só aceita mudanças **retrocompatíveis** (compatibilidade `BACKWARD`). Adicionar um campo **com `default`** passa; remover um campo obrigatório ou mudar o tipo dele é recusado na hora de publicar.
