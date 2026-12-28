// -----------------------------------------------------------------------
// <copyright file="AzurePersistenceExtensions.cs" company="Petabridge, LLC">
//      Copyright (C) 2015 - 2023 Petabridge, LLC <https://petabridge.com>
// </copyright>
// -----------------------------------------------------------------------

using System;
using System.Text;
using Akka.Actor;
using Akka.Configuration;
using Akka.Hosting;
using Akka.Persistence.Azure.Journal;
using Akka.Persistence.Azure.Query;
using Akka.Persistence.Azure.Snapshot;
using Akka.Persistence.Hosting;
using Azure.Core;
using Azure.Data.Tables;
using Azure.Storage.Blobs;

namespace Akka.Persistence.Azure.Hosting
{
    /// <summary>
    /// Extension methods for Akka.Hosting and Akka.Azure.Persistence
    /// </summary>
    public static class AzurePersistenceExtensions
    {
        public const string DefaultTableName = "AkkaPersistenceDefaultTable";
        public const string DefaultBlobContainerName = "akka-persistence-default-container";

        /// <summary>
        /// Default identifier for Azure Table Storage journal plugin
        /// </summary>
        public const string DefaultJournalIdentifier = "azure-table";

        /// <summary>
        /// Default identifier for Azure Blob Storage snapshot store plugin
        /// </summary>
        public const string DefaultSnapshotIdentifier = "azure-blob-store";

        /// <summary>
        ///     Add an AzureTableStorage journal Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="tableServiceClientFactory">
        ///     The Azure <see cref="TableServiceClient"/> to be used by the journal.
        /// </param>
        /// <param name="autoInitialize">
        ///     Automatically create the Table Storage table and Storage blob if no existing table is found
        /// </param>
        /// <param name="tableName">
        ///     The Azure table we'll be connecting to.
        /// </param>
        /// <param name="journalBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceJournalBuilder"/> instance
        ///     to set up event adapters.
        /// </param>
        /// <param name="isDefault">
        ///     Indicates if this journal instance is the default persistence journal for the <see cref="ActorSystem"/>
        /// </param>
        /// <param name="identifier">
        ///     The journal identifier, defaults to DefaultJournalIdentifier
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>        
        public static AkkaConfigurationBuilder WithAzureTableJournal(this AkkaConfigurationBuilder builder,
            Func<TableServiceClient> tableServiceClientFactory,
            bool autoInitialize = true,
            string tableName = DefaultTableName,
            Action<AkkaPersistenceJournalBuilder>? journalBuilder = null,
            bool isDefault = true,
            string identifier = DefaultJournalIdentifier)
        {
            if (tableServiceClientFactory is null)
                throw new ArgumentNullException(nameof(tableServiceClientFactory));
            
            var options = new AzureTableStorageJournalOptions(isDefault, identifier)
            {
                TableServiceClientFactory = tableServiceClientFactory,
                AutoInitialize = autoInitialize,
                TableName = tableName
            };

            return WithAzureTableJournal(builder, options, journalBuilder);
        }

        /// <summary>
        ///     Add an AzureTableStorage journal Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="serviceUri">
        ///     A <see cref="Uri"/> referencing the Azure Storage Table service.
        ///     This is likely to be similar to "https://{account_name}.table.core.windows.net".
        /// </param>
        /// <param name="defaultAzureCredential">
        ///     The <see cref="TokenCredential"/> used to sign API requests.
        /// </param>
        /// <param name="tableClientOptions">
        ///     Optional client options that define the transport pipeline policies for authentication,
        ///     retries, etc., that are applied to every request.
        /// </param>
        /// <param name="autoInitialize">
        ///     Automatically create the Table Storage table and Storage blob if no existing table is found
        /// </param>
        /// <param name="tableName">
        ///     The Azure table we'll be connecting to.
        /// </param>
        /// <param name="journalBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceJournalBuilder"/> instance
        ///     to set up event adapters.
        /// </param>
        /// <param name="isDefault">
        ///     Indicates if this journal instance is the default persistence journal for the <see cref="ActorSystem"/>
        /// </param>
        /// <param name="identifier">
        ///     The journal identifier, defaults to DefaultJournalIdentifier
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>        
        public static AkkaConfigurationBuilder WithAzureTableJournal(this AkkaConfigurationBuilder builder,
            Uri serviceUri,
            TokenCredential defaultAzureCredential,
            TableClientOptions? tableClientOptions = null,
            bool autoInitialize = true,
            string tableName = DefaultTableName,
            Action<AkkaPersistenceJournalBuilder>? journalBuilder = null,
            bool isDefault = true,
            string identifier = DefaultJournalIdentifier)
        {
            if (serviceUri is null)
                throw new ArgumentNullException(nameof(serviceUri));
            
            if (defaultAzureCredential is null)
                throw new ArgumentNullException(nameof(defaultAzureCredential));
            
            var options = new AzureTableStorageJournalOptions(isDefault, identifier)
            {
                ServiceUri = serviceUri,
                AzureCredential = defaultAzureCredential,
                TableClientOptions = tableClientOptions,
                AutoInitialize = autoInitialize,
                TableName = tableName
            };

            return WithAzureTableJournal(builder, options, journalBuilder);
        }

        /// <summary>
        ///     Add an AzureTableStorage journal Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="connectionString">
        ///     The connection string for connecting to Windows Azure table storage.
        /// </param>
        /// <param name="autoInitialize">
        ///     Automatically create the Table Storage table and Storage blob if no existing table is found
        /// </param>
        /// <param name="tableName">
        ///     The Azure table we'll be connecting to.
        /// </param>
        /// <param name="journalBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceJournalBuilder"/> instance
        ///     to set up event adapters.
        /// </param>
        /// <param name="isDefault">
        ///     Indicates if this journal instance is the default persistence journal for the <see cref="ActorSystem"/>
        /// </param>
        /// <param name="identifier">
        ///     The journal identifier, defaults to DefaultJournalIdentifier
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureTableJournal(this AkkaConfigurationBuilder builder,
            string connectionString, 
            bool autoInitialize = true,
            string tableName = DefaultTableName,
            Action<AkkaPersistenceJournalBuilder>? journalBuilder = null,
            bool isDefault = true,
            string identifier = DefaultJournalIdentifier)
        {
            if (string.IsNullOrWhiteSpace(connectionString))
                throw new ArgumentNullException(nameof(connectionString));
            
            var options = new AzureTableStorageJournalOptions(isDefault, identifier)
            {
                ConnectionString = connectionString,
                AutoInitialize = autoInitialize,
                TableName = tableName
            };

            return WithAzureTableJournal(builder, options, journalBuilder);
        }

        /// <summary>
        ///     Add an AzureTableStorage journal as the default Akka.Persistence
        ///     implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="configure">
        ///     A delegate that can be used to configure an <see cref="AzureTableStorageJournalSetup"/> instance
        ///     to set up the AzureTableStorage journal.
        /// </param>
        /// <param name="journalBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceJournalBuilder"/> instance
        ///     to set up event adapters.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureTableJournal(
            this AkkaConfigurationBuilder builder,
            Action<AzureTableStorageJournalSetup> configure,
            Action<AkkaPersistenceJournalBuilder>? journalBuilder = null)
        {
            if (configure is null)
                throw new ArgumentNullException(nameof(configure));
            
            var setup = new AzureTableStorageJournalSetup();
            configure(setup);
            return WithAzureTableJournal(builder, setup, journalBuilder);
        }

        /// <summary>
        ///     Add an AzureTableStorage journal Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="configure">
        ///     A delegate that can be used to configure an <see cref="AzureTableStorageJournalOptions"/> instance
        ///     to set up the AzureTableStorage journal.
        /// </param>
        /// <param name="isDefault">
        ///     Indicates if this journal instance is the default persistence journal for the <see cref="ActorSystem"/>
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureTableJournal(
            this AkkaConfigurationBuilder builder,
            Action<AzureTableStorageJournalOptions> configure,
            bool isDefault = true)
        {
            if (configure is null)
                throw new ArgumentNullException(nameof(configure));
            
            var options = new AzureTableStorageJournalOptions(isDefault);
            configure(options);
            return WithAzureTableJournal(builder, options);
        }
        
        /// <summary>
        ///     Add an AzureTableStorage journal as the default Akka.Persistence
        ///     implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="setup">
        ///     An <see cref="AzureTableStorageJournalSetup"/> instance that will be used to set up
        ///     the AzureTableStorage journal.
        /// </param>
        /// <param name="journalBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceJournalBuilder"/> instance
        ///     to set up event adapters.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureTableJournal(
            this AkkaConfigurationBuilder builder,
            AzureTableStorageJournalSetup setup,
            Action<AkkaPersistenceJournalBuilder>? journalBuilder = null)
        {
            if (setup is null)
                throw new ArgumentNullException(nameof(setup));
            
            builder.AddHocon("akka.persistence.journal.plugin = \"akka.persistence.journal.azure-table\"", HoconAddMode.Prepend);
            builder.AddSetup(setup);

            // PUSH DEFAULT CONFIG TO END
            builder.AddHocon(AzurePersistence.DefaultConfig, HoconAddMode.Append);

            // Event adapters should be configured through options-based methods instead
            if (journalBuilder != null)
            {
                var journalOptions = new AzureTableStorageJournalOptions(true, DefaultJournalIdentifier);
                return builder.WithJournal(journalOptions, journalBuilder);
            }

            return builder.WithJournal(new SetupJournalOptions());
        }
        
        /// <summary>
        ///     Add an AzureTableStorage journal Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="options">
        ///     An <see cref="AzureTableStorageJournalOptions"/> instance that will be used to set up
        ///     the AzureTableStorage journal.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureTableJournal(
            this AkkaConfigurationBuilder builder,
            AzureTableStorageJournalOptions options)
        {
            return WithAzureTableJournal(builder, options, null);
        }

        /// <summary>
        ///     Add an AzureTableStorage journal Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="options">
        ///     An <see cref="AzureTableStorageJournalOptions"/> instance that will be used to set up
        ///     the AzureTableStorage journal.
        /// </param>
        /// <param name="journalBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceJournalBuilder"/> instance
        ///     to set up event adapters and health checks.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureTableJournal(
            this AkkaConfigurationBuilder builder,
            AzureTableStorageJournalOptions options,
            Action<AkkaPersistenceJournalBuilder>? journalBuilder)
        {
            if (options is null)
                throw new ArgumentNullException(nameof(options));

            // Apply factory methods/credentials to Setup before using unified API
            options.Apply(builder);

            return builder
                .WithJournal(options, journalBuilder)
                .AddHocon(options.DefaultQueryConfig, HoconAddMode.Append);
        }
        
        /// <summary>
        ///     Add an AzureBlobStorage snapshot-store Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="blobServiceClientFactory">
        ///     The Azure <see cref="BlobServiceClient"/> to be used by the snapshot store.
        /// </param>
        /// <param name="autoInitialize">
        ///     Automatically create the Table Storage table and Storage blob if no existing table is found
        /// </param>
        /// <param name="containerName">
        ///     The table of the container we'll be using to serialize these blobs.
        /// </param>
        /// <param name="isDefault">
        ///     Indicates if this journal instance is the default persistence journal for the <see cref="ActorSystem"/>
        /// </param>
        /// <param name="identifier">
        ///     The journal identifier, defaults to DefaultSnapshotIdentifier
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureBlobsSnapshotStore(
            this AkkaConfigurationBuilder builder,
            Func<BlobServiceClient> blobServiceClientFactory,
            bool autoInitialize = true,
            string containerName = DefaultBlobContainerName,
            bool isDefault = true,
            string identifier = DefaultSnapshotIdentifier)
        {
            if (blobServiceClientFactory is null)
                throw new ArgumentNullException(nameof(blobServiceClientFactory));
            
            var options = new AzureBlobSnapshotOptions(isDefault, identifier)
            {
                BlobServiceClientFactory = blobServiceClientFactory,
                AutoInitialize = autoInitialize,
                ContainerName = containerName
            };
            
            return WithAzureBlobsSnapshotStore(builder, options);
        }

        /// <summary>
        ///     Add an AzureBlobStorage snapshot-store Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="serviceUri">
        ///     A <see cref="Uri"/> referencing the Azure Storage blob service.
        ///     This is likely to be similar to "https://{account_name}.blob.core.windows.net".
        /// </param>
        /// <param name="defaultAzureCredential">
        ///     The <see cref="TokenCredential"/> used to sign API requests.
        /// </param>
        /// <param name="blobClientOptions">
        ///     Optional client options that define the transport pipeline policies for authentication,
        ///     retries, etc., that are applied to every request.
        /// </param>
        /// <param name="autoInitialize">
        ///     Automatically create the Table Storage table and Storage blob if no existing table is found
        /// </param>
        /// <param name="containerName">
        ///     The table of the container we'll be using to serialize these blobs.
        /// </param>
        /// <param name="isDefault">
        ///     Indicates if this journal instance is the default persistence journal for the <see cref="ActorSystem"/>
        /// </param>
        /// <param name="identifier">
        ///     The journal identifier, defaults to DefaultSnapshotIdentifier
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureBlobsSnapshotStore(
            this AkkaConfigurationBuilder builder,
            Uri serviceUri,
            TokenCredential defaultAzureCredential,
            BlobClientOptions? blobClientOptions = null,
            bool autoInitialize = true,
            string containerName = DefaultBlobContainerName,
            bool isDefault = true,
            string identifier = DefaultSnapshotIdentifier)
        {
            if (serviceUri is null)
                throw new ArgumentNullException(nameof(serviceUri));
            
            if (defaultAzureCredential is null)
                throw new ArgumentNullException(nameof(defaultAzureCredential));
            
            var options = new AzureBlobSnapshotOptions(isDefault, identifier)
            {
                ServiceUri = serviceUri,
                AzureCredential = defaultAzureCredential,
                BlobClientOptions = blobClientOptions,
                AutoInitialize = autoInitialize,
                ContainerName = containerName
            };
            
            return WithAzureBlobsSnapshotStore(builder, options);
        }

        /// <summary>
        ///     Add an AzureBlobStorage snapshot-store Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="connectionString">
        ///     The connection string for connecting to Windows Azure table storage.
        /// </param>
        /// <param name="autoInitialize">
        ///     Automatically create the Table Storage table and Storage blob if no existing table is found
        /// </param>
        /// <param name="containerName">
        ///     The table of the container we'll be using to serialize these blobs.
        /// </param>
        /// <param name="isDefault">
        ///     Indicates if this journal instance is the default persistence journal for the <see cref="ActorSystem"/>
        /// </param>
        /// <param name="identifier">
        ///     The journal identifier, defaults to DefaultSnapshotIdentifier
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureBlobsSnapshotStore(
            this AkkaConfigurationBuilder builder,
            string connectionString, 
            bool autoInitialize = true,
            string containerName = DefaultBlobContainerName,
            bool isDefault = true,
            string identifier = DefaultSnapshotIdentifier)
        {
            if (string.IsNullOrWhiteSpace(connectionString))
                throw new ArgumentNullException(nameof(connectionString));

            var options = new AzureBlobSnapshotOptions(isDefault, identifier)
            {
                ConnectionString = connectionString,
                AutoInitialize = autoInitialize,
                ContainerName = containerName
            };

            return WithAzureBlobsSnapshotStore(builder, options);
        }

        /// <summary>
        ///     Add an AzureBlobStorage snapshot-store as the default Akka.Persistence
        ///     implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="configure">
        ///     A delegate that can be used to configure an <see cref="AzureBlobSnapshotSetup"/> instance
        ///     to set up the AzureBlobStorage snapshot-store.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureBlobsSnapshotStore(
            this AkkaConfigurationBuilder builder,
            Action<AzureBlobSnapshotSetup> configure)
        {
            if (configure is null)
                throw new ArgumentNullException(nameof(configure));
            
            var setup = new AzureBlobSnapshotSetup();
            configure(setup);
            
            return WithAzureBlobsSnapshotStore(builder, setup);
        }
        
        /// <summary>
        ///     Add an AzureBlobStorage snapshot-store Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="configure">
        ///     A delegate that can be used to configure an <see cref="AzureBlobSnapshotOptions"/> instance
        ///     to set up the AzureBlobStorage snapshot-store.
        /// </param>
        /// <param name="isDefault">
        ///     Indicates if this journal instance is the default persistence journal for the <see cref="ActorSystem"/>
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureBlobsSnapshotStore(
            this AkkaConfigurationBuilder builder,
            Action<AzureBlobSnapshotOptions> configure,
            bool isDefault = true)
        {
            if (configure is null)
                throw new ArgumentNullException(nameof(configure));
            
            var options = new AzureBlobSnapshotOptions(isDefault);
            configure(options);
            
            return WithAzureBlobsSnapshotStore(builder, options);
        }
        
        /// <summary>
        ///     Add an AzureBlobStorage snapshot-store as the default Akka.Persistence
        ///     implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="setup">
        ///     An <see cref="AzureBlobSnapshotSetup"/> instance that will be used to set up
        ///     the AzureBlobStorage snapshot-store.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureBlobsSnapshotStore(
            this AkkaConfigurationBuilder builder,
            AzureBlobSnapshotSetup setup)
        {
            if (setup is null)
                throw new ArgumentNullException(nameof(setup));

            builder.AddHocon("akka.persistence.snapshot-store.plugin = \"akka.persistence.snapshot-store.azure-blob-store\"", HoconAddMode.Prepend);
            builder.AddSetup(setup);
            
            // PUSH DEFAULT CONFIG TO END
            builder.AddHocon(AzurePersistence.DefaultConfig, HoconAddMode.Append);

            return builder.WithSnapshot(new SetupSnapshotOptions());
        }

        /// <summary>
        ///     Add an AzureBlobStorage snapshot-store Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="options">
        ///     An <see cref="AzureBlobSnapshotOptions"/> instance that will be used to set up
        ///     the AzureBlobStorage snapshot-store.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureBlobsSnapshotStore(
            this AkkaConfigurationBuilder builder,
            AzureBlobSnapshotOptions options)
        {
            return WithAzureBlobsSnapshotStore(builder, options, null);
        }

        /// <summary>
        ///     Add an AzureBlobStorage snapshot-store Akka.Persistence implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="options">
        ///     An <see cref="AzureBlobSnapshotOptions"/> instance that will be used to set up
        ///     the AzureBlobStorage snapshot-store.
        /// </param>
        /// <param name="snapshotBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceSnapshotBuilder"/> instance
        ///     to set up snapshot store health checks.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzureBlobsSnapshotStore(
            this AkkaConfigurationBuilder builder,
            AzureBlobSnapshotOptions options,
            Action<AkkaPersistenceSnapshotBuilder>? snapshotBuilder)
        {
            if (options is null)
                throw new ArgumentNullException(nameof(options));

            // Apply factory methods/credentials to Setup before using unified API
            options.Apply(builder);

            return builder.WithSnapshot(options, snapshotBuilder);
        }

        /// <summary>
        ///     Adds both AzureTableStorage journal and AzureBlobStorage snapshot-store as the default Akka.Persistence
        ///     implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="connectionString">
        ///     The connection string for connecting to Windows Azure table storage.
        /// </param>
        /// <param name="autoInitialize">
        ///     Automatically create the Table Storage table and Storage blob if no existing table is found
        /// </param>
        /// <param name="containerName">
        ///     The table of the container we'll be using to serialize these blobs.
        /// </param>
        /// <param name="tableName">
        ///     The Azure table we'll be connecting to.
        /// </param>
        /// <param name="journalBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceJournalBuilder"/> instance
        ///     to set up event adapters.
        /// </param>
        /// <param name="snapshotBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceSnapshotBuilder"/> instance
        ///     to set up snapshot store health checks.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzurePersistence(
            this AkkaConfigurationBuilder builder,
            string connectionString,
            bool autoInitialize = true,
            string containerName = DefaultBlobContainerName,
            string tableName = DefaultTableName,
            Action<AkkaPersistenceJournalBuilder>? journalBuilder = null,
            Action<AkkaPersistenceSnapshotBuilder>? snapshotBuilder = null)
        {
            builder.WithAzureTableJournal(connectionString, autoInitialize, tableName, journalBuilder);

            // Use simpler overload for snapshot store, or options-based if builder provided
            if (snapshotBuilder != null)
            {
                var snapshotOptions = new AzureBlobSnapshotOptions(isDefault: true, identifier: DefaultSnapshotIdentifier)
                {
                    ConnectionString = connectionString,
                    AutoInitialize = autoInitialize,
                    ContainerName = containerName
                };
                builder.WithAzureBlobsSnapshotStore(snapshotOptions, snapshotBuilder);
            }
            else
            {
                builder.WithAzureBlobsSnapshotStore(connectionString, autoInitialize, containerName);
            }

            return builder;
        }

        /// <summary>
        ///     Adds both AzureTableStorage journal and AzureBlobStorage snapshot-store as the default Akka.Persistence
        ///     implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="blobStorageServiceUri">
        ///     A <see cref="Uri"/> referencing the Azure Storage blob service.
        ///     This is likely to be similar to "https://{account_name}.blob.core.windows.net".
        /// </param>
        /// <param name="tableStorageServiceUri">
        ///     A <see cref="Uri"/> referencing the Azure Storage Table service.
        ///     This is likely to be similar to "https://{account_name}.table.core.windows.net".
        /// </param>
        /// <param name="defaultAzureCredential">
        ///     The <see cref="TokenCredential"/> used to sign API requests.
        /// </param>
        /// <param name="blobClientOptions">
        ///     Optional client options that define the transport pipeline policies for authentication,
        ///     retries, etc., that are applied to every request.
        /// </param>
        /// <param name="tableClientOptions">
        ///     Optional client options that define the transport pipeline policies for authentication,
        ///     retries, etc., that are applied to every request.
        /// </param>
        /// <param name="autoInitialize">
        ///     Automatically create the Table Storage table and Storage blob if no existing table is found
        /// </param>
        /// <param name="containerName">
        ///     The table of the container we'll be using to serialize these blobs.
        /// </param>
        /// <param name="tableName">
        ///     The Azure table we'll be connecting to.
        /// </param>
        /// <param name="journalBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceJournalBuilder"/> instance
        ///     to set up event adapters.
        /// </param>
        /// <param name="snapshotBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceSnapshotBuilder"/> instance
        ///     to set up snapshot store health checks.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzurePersistence(
            this AkkaConfigurationBuilder builder,
            Uri blobStorageServiceUri,
            Uri tableStorageServiceUri,
            TokenCredential defaultAzureCredential,
            BlobClientOptions? blobClientOptions = null,
            TableClientOptions? tableClientOptions = null,
            bool autoInitialize = true,
            string containerName = DefaultBlobContainerName,
            string tableName = DefaultTableName,
            Action<AkkaPersistenceJournalBuilder>? journalBuilder = null,
            Action<AkkaPersistenceSnapshotBuilder>? snapshotBuilder = null)
        {
            builder.WithAzureTableJournal(tableStorageServiceUri, defaultAzureCredential, tableClientOptions, autoInitialize, tableName, journalBuilder);

            // Use simpler overload for snapshot store, or options-based if builder provided
            if (snapshotBuilder != null)
            {
                var snapshotOptions = new AzureBlobSnapshotOptions(isDefault: true, identifier: DefaultSnapshotIdentifier)
                {
                    ServiceUri = blobStorageServiceUri,
                    AzureCredential = defaultAzureCredential,
                    BlobClientOptions = blobClientOptions,
                    AutoInitialize = autoInitialize,
                    ContainerName = containerName
                };
                builder.WithAzureBlobsSnapshotStore(snapshotOptions, snapshotBuilder);
            }
            else
            {
                builder.WithAzureBlobsSnapshotStore(blobStorageServiceUri, defaultAzureCredential, blobClientOptions, autoInitialize, containerName);
            }

            return builder;
        }

        /// <summary>
        ///     Adds both AzureTableStorage journal and AzureBlobStorage snapshot-store as the default Akka.Persistence
        ///     implementations for a given <see cref="ActorSystem"/>.
        /// </summary>
        /// <param name="builder">
        ///     The <see cref="AkkaConfigurationBuilder"/> builder instance being configured.
        /// </param>
        /// <param name="tableServiceClientFactory">
        ///     The Azure <see cref="TableServiceClient"/> to be used by the journal.
        /// </param>
        /// <param name="blobServiceClientFactory">
        ///     The Azure <see cref="BlobServiceClient"/> to be used by the snapshot store.
        /// </param>
        /// <param name="autoInitialize">
        ///     Automatically create the Table Storage table and Storage blob if no existing table is found
        /// </param>
        /// <param name="containerName">
        ///     The table of the container we'll be using to serialize these blobs.
        /// </param>
        /// <param name="tableName">
        ///     The Azure table we'll be connecting to.
        /// </param>
        /// <param name="journalBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceJournalBuilder"/> instance
        ///     to set up event adapters.
        /// </param>
        /// <param name="snapshotBuilder">
        ///     A delegate that can be used to configure an <see cref="AkkaPersistenceSnapshotBuilder"/> instance
        ///     to set up snapshot store health checks.
        /// </param>
        /// <returns>
        ///     The same <see cref="AkkaConfigurationBuilder"/> instance originally passed in.
        /// </returns>
        public static AkkaConfigurationBuilder WithAzurePersistence(
            this AkkaConfigurationBuilder builder,
            Func<TableServiceClient> tableServiceClientFactory,
            Func<BlobServiceClient> blobServiceClientFactory,
            bool autoInitialize = true,
            string containerName = DefaultBlobContainerName,
            string tableName = DefaultTableName,
            Action<AkkaPersistenceJournalBuilder>? journalBuilder = null,
            Action<AkkaPersistenceSnapshotBuilder>? snapshotBuilder = null)
        {
            builder.WithAzureTableJournal(tableServiceClientFactory, autoInitialize, tableName, journalBuilder);

            // Use simpler overload for snapshot store, or options-based if builder provided
            if (snapshotBuilder != null)
            {
                var snapshotOptions = new AzureBlobSnapshotOptions(isDefault: true, identifier: DefaultSnapshotIdentifier)
                {
                    BlobServiceClientFactory = blobServiceClientFactory,
                    AutoInitialize = autoInitialize,
                    ContainerName = containerName
                };
                builder.WithAzureBlobsSnapshotStore(snapshotOptions, snapshotBuilder);
            }
            else
            {
                builder.WithAzureBlobsSnapshotStore(blobServiceClientFactory, autoInitialize, containerName);
            }

            return builder;
        }

        // The Setup overloads keep their settings in the Setup. These only name the plugin types, which
        // Akka.DynamicTypeLoading off needs, and add no HOCON of their own.
        private sealed class SetupJournalOptions
            : JournalOptions<AzureTableStorageJournal, AzureTableStorageReadJournalProvider>
        {
            public SetupJournalOptions() : base(false)
            {
            }

            public override string Identifier { get; set; } = DefaultJournalIdentifier;

            protected override Config InternalDefaultConfig => Config.Empty;

            protected override StringBuilder Build(StringBuilder sb) => sb;
        }

        private sealed class SetupSnapshotOptions : SnapshotOptions<AzureBlobSnapshotStore>
        {
            public SetupSnapshotOptions() : base(false)
            {
            }

            public override string Identifier { get; set; } = DefaultSnapshotIdentifier;

            protected override Config InternalDefaultConfig => Config.Empty;

            protected override StringBuilder Build(StringBuilder sb) => sb;
        }
    }
}
