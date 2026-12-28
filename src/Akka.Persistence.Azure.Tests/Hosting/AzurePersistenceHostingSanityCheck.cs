using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Akka.Actor;
using Akka.Event;
using Akka.Hosting;
using Akka.Persistence.Azure.Hosting;
using Akka.Persistence.Azure.Journal;
using Akka.Persistence.Azure.Query;
using Akka.Persistence.Azure.Snapshot;
using Akka.Persistence.Azure.Tests.Helper;
using Akka.Persistence.Hosting;
using Akka.Persistence.Query;
using Akka.Serialization;
using Akka.Streams;
using Akka.Streams.Dsl;
using Akka.TestKit.Xunit.Internals;
using Azure.Data.Tables;
using Azure.Identity;
using Azure.Storage.Blobs;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Persistence.Azure.Tests.Hosting
{
    [Collection("AzureSpecs")]
    public class AzurePersistenceHostingSanityCheck
    {
        private readonly AzuriteFixture _fixture;
        private readonly ITestOutputHelper _output;
        private readonly string _setupTableName = $"setup{Guid.NewGuid():N}";
        private readonly string _setupContainerName = $"setup{Guid.NewGuid():N}";

        public AzurePersistenceHostingSanityCheck(AzuriteFixture fixture, ITestOutputHelper output)
        {
            _output = output;
            _fixture = fixture;
        }

        public enum StartMethod
        {
            ConnectionString,
            TokenCredential,
            ServiceClient,
            Setup,
            GenericHosting
        }

        private async Task<IHost> StartHost(Action<AkkaConfigurationBuilder> testSetup, StartMethod startMethod)
        {
            var conn = _fixture.ConnectionString;
            
            var host = new HostBuilder()
                .ConfigureServices(collection =>
                {
                    var tableClient = new TableServiceClient(conn);
                    var blobClient = new BlobServiceClient(conn);
                    collection.AddAkka("MyActorSys", builder =>
                    {
                        builder.WithCustomSerializer("test-json", new[] { typeof(List<int>) },
                            system => new NewtonSoftJsonSerializer(system));
                        switch (startMethod)
                        {
                            case StartMethod.ConnectionString:
                                builder.WithAzurePersistence(conn);
                                break;
                            case StartMethod.TokenCredential: // Doesn't work with Azurite
                                var credential = new DefaultAzureCredential();
                                builder
                                    .WithAzureTableJournal(opt =>
                                    {
                                        opt.ServiceUri = new Uri("http://127.0.0.1:10002");
                                        opt.AzureCredential = credential;
                                    }, true)
                                    .WithAzureBlobsSnapshotStore(opt =>
                                    {
                                        opt.ServiceUri = new Uri("http://127.0.0.1:10000");
                                        opt.AzureCredential = credential;
                                    }, true);
                                break;
                            case StartMethod.ServiceClient:
                                builder.WithAzurePersistence(
                                    tableServiceClientFactory: () => tableClient,
                                    blobServiceClientFactory: () => blobClient
                                );
                                break;
                            case StartMethod.Setup:
                                builder
                                    .WithAzureTableJournal(new AzureTableStorageJournalSetup
                                    {
                                        ConnectionString = conn,
                                        TableName = _setupTableName
                                    })
                                    .WithAzureBlobsSnapshotStore(new AzureBlobSnapshotSetup
                                    {
                                        ConnectionString = conn,
                                        ContainerName = _setupContainerName
                                    });
                                break;
                            case StartMethod.GenericHosting:
                                // no plugin extension method, and a default journal with an identifier of its own
                                builder.WithJournalAndSnapshot(
                                    new AzureTableStorageJournalOptions(true, "custom") { ConnectionString = conn, AutoInitialize = true },
                                    new AzureBlobSnapshotOptions { ConnectionString = conn, AutoInitialize = true });
                                break;
                            default:
                                throw new ArgumentOutOfRangeException(nameof(startMethod));
                        }
                        testSetup(builder);
                    });
                }).Build();

            await host.StartAsync();
            return host;
        }

        public sealed class MyPersistenceActor : ReceivePersistentActor
        {
            private List<int> _values = new List<int>();

            public MyPersistenceActor(string persistenceId)
            {
                PersistenceId = persistenceId;

                Recover<SnapshotOffer>(offer =>
                {
                    if (offer.Snapshot is IEnumerable<int> ints)
                    {
                        _values = new List<int>(ints);
                    }
                });

                Recover<int>(i => { _values.Add(i); });

                Command<int>(i =>
                {
                    Persist(i, i1 =>
                    {
                        _values.Add(i);
                        if (LastSequenceNr % 2 == 0)
                        {
                            SaveSnapshot(_values);
                        }

                        Sender.Tell("ACK");
                    });
                });

                Command<string>(str => str.Equals("getall"), s => { Sender.Tell(_values.ToArray()); });

                Command<SaveSnapshotSuccess>(s => { });
            }

            public override string PersistenceId { get; }
        }

        [Theory]
        [InlineData(StartMethod.ConnectionString)]
        // [InlineData(StartMethod.TokenCredential)] // Doesn't work with Azurite
        [InlineData(StartMethod.ServiceClient)]
        [InlineData(StartMethod.Setup)]
        [InlineData(StartMethod.GenericHosting)]
        public async Task ShouldLaunchAzurePersistence(StartMethod startMethod)
        {
           // arrange
            var persistenceId = $"ac1-{Guid.NewGuid():N}"; // Unique per test run to avoid state pollution
            using var host = await StartHost(builder => {

                    builder.StartActors((system, registry) =>
                    {
                        var myActor = system.ActorOf(Props.Create(() => new MyPersistenceActor(persistenceId)), "actor1");
                        registry.Register<MyPersistenceActor>(myActor);
                    })
                    .WithActors((system, registry) =>
                    {
                        var extSystem = (ExtendedActorSystem)system;
                        var logger = extSystem.SystemActorOf(Props.Create(() => new TestOutputLogger(_output)), "log-test");
                        logger.Tell(new InitializeLogger(system.EventStream));
                    });
            }, startMethod);

            var actorSystem = host.Services.GetRequiredService<ActorSystem>();
            var actorRegistry = host.Services.GetRequiredService<ActorRegistry>();
            var myPersistentActor = actorRegistry.Get<MyPersistenceActor>();
            
            // act
            var resp1 = await myPersistentActor.Ask<string>(1, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
            var resp2 = await myPersistentActor.Ask<string>(2, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
            var snapshot = await myPersistentActor.Ask<int[]>("getall", TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);

            // assert
            Assert.Equal(new[] {1, 2}, snapshot);

            // kill + recreate actor with same PersistentId
            await myPersistentActor.GracefulStop(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
            var myPersistentActor2 = actorSystem.ActorOf(Props.Create(() => new MyPersistenceActor(persistenceId)), "actor1a");
            
            var snapshot2 = await myPersistentActor2.Ask<int[]>("getall", TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
            Assert.Equal(new[] {1, 2}, snapshot2);
            
            // the read journal starts and sees the events
            var events = await actorSystem
                .ReadJournalFor<AzureTableStorageReadJournal>(AzureTableStorageReadJournal.Identifier)
                .CurrentEventsByPersistenceId(persistenceId, 0, long.MaxValue)
                .RunWith(Sink.Seq<EventEnvelope>(), actorSystem.Materializer());
            Assert.Equal(new object[] { 1, 2 }, events.Select(e => e.Event));

            // the Setup values win over the options defaults
            if (startMethod == StartMethod.Setup)
            {
                var ct = TestContext.Current.CancellationToken;
                var tables = new TableServiceClient(_fixture.ConnectionString)
                    .QueryAsync(t => t.Name == _setupTableName, cancellationToken: ct);
                Assert.True(await tables.GetAsyncEnumerator(ct).MoveNextAsync());
                Assert.True(await new BlobContainerClient(_fixture.ConnectionString, _setupContainerName).ExistsAsync(ct));
            }

            // validate configs
            var config = actorSystem.Settings.Config;
            var journalId = startMethod == StartMethod.GenericHosting ? "custom" : "azure-table";
            Assert.Equal($"akka.persistence.journal.{journalId}", config.GetString("akka.persistence.journal.plugin"));
            Assert.Equal("akka.persistence.snapshot-store.azure-blob-store", config.GetString("akka.persistence.snapshot-store.plugin"));
        }
    }
}
