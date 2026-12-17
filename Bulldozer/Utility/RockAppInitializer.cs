// <copyright>
// Copyright 2026 by Kingdom First Solutions
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// </copyright>
//
using System;
using System.Collections.Generic;
using System.Configuration;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Rock.Configuration;
using Rock.Data;
using Rock.Lava;
using Rock.Lava.Fluid;

namespace Bulldozer.Utility
{
    /// <summary>
    /// Sets up the parts of Rock that its web site normally starts, so Rock code can run inside Bulldozer.
    /// </summary>
    /// <remarks>
    /// Since Rock v17, RockContext reads its connection string from RockApp.Current, which only Rock's web startup
    /// creates, and Lava needs an engine that the web startup registers. RockApp's constructor and Current setter are
    /// internal to Rock, so they are reached by reflection. This mirrors Rock's RockApplicationStartupHelper.InitializeRockApp
    /// and InitializeLava, keeping only what an import needs.
    /// </remarks>
    public static class RockAppInitializer
    {
        private static readonly object _initializeLock = new object();
        private static bool _isInitialized;

        /// <summary>
        /// Creates Rock's RockApp and Lava engine if they don't exist yet. Safe to call more than once.
        /// The connection string is read from the RockContext connection string in the app config each time
        /// Rock asks for it, so a destination chosen after this call is still used.
        /// </summary>
        public static void EnsureInitialized()
        {
            if ( _isInitialized )
            {
                return;
            }

            lock ( _initializeLock )
            {
                if ( _isInitialized )
                {
                    return;
                }

                InitializeRockApp();
                InitializeLava();
                _isInitialized = true;
            }
        }

        private static void InitializeRockApp()
        {
            if ( RockApp.Current != null )
            {
                return;
            }

            var rockAssembly = typeof( RockApp ).Assembly;
            var initializationSettings = new BulldozerInitializationSettings();

            var services = new ServiceCollection();
            services.AddSingleton<IInitializationSettings>( initializationSettings );
            services.AddSingleton<IHostingSettings>( new BulldozerHostingSettings( initializationSettings.NodeName ) );
            services.AddSingleton( typeof( IDatabaseConfiguration ), rockAssembly.GetType( "Rock.Configuration.DatabaseConfiguration", true ) );
            services.AddScoped<RockContext>();

            var rockContextFactoryType = rockAssembly.GetType( "Rock.Data.RockContextFactory", false );
            if ( rockContextFactoryType != null )
            {
                services.AddSingleton( typeof( IRockContextFactory ), rockContextFactoryType );
            }

            var serviceProvider = services.BuildServiceProvider();

            var rockApp = ( RockApp ) Activator.CreateInstance( typeof( RockApp ), BindingFlags.Instance | BindingFlags.NonPublic, null, new object[] { serviceProvider }, null );

            // Rock's web startup marks the database available once it has connected; code such as Lava entity commands checks it.
            var databaseConfiguration = serviceProvider.GetRequiredService<IDatabaseConfiguration>();
            databaseConfiguration.GetType().GetProperty( "IsDatabaseAvailable" )?.SetValue( databaseConfiguration, true );

            typeof( RockApp ).GetProperty( nameof( RockApp.Current ) ).GetSetMethod( true ).Invoke( null, new object[] { rockApp } );
        }

        private static void InitializeLava()
        {
            if ( LavaService.GetCurrentEngine() != null )
            {
                return;
            }

            // Fluid is Rock's Lava engine from v17 on. Rock's own filters are registered as the web startup does;
            // custom tags, blocks and shortcodes are not, because imports don't render them.
            var engine = new FluidEngine();
            engine.RegisterFilters( typeof( Rock.Lava.Filters.TemplateFilters ) );

            var rockLavaFiltersType = typeof( RockApp ).Assembly.GetType( "Rock.Lava.LavaFilters", false );
            if ( rockLavaFiltersType != null )
            {
                engine.RegisterFilters( rockLavaFiltersType );
            }

            engine.Initialize( new LavaEngineConfigurationOptions
            {
                CacheService = new WebsiteLavaTemplateCacheService(),
                DefaultEnabledCommands = new List<string>()
            } );

            LavaService.SetCurrentEngine( engine );
        }

        /// <summary>
        /// Rock initialization settings read from Bulldozer's app config.
        /// </summary>
        private class BulldozerInitializationSettings : IInitializationSettings
        {
            public bool IsRunScheduledJobsEnabled => false;

            public string OrganizationTimeZone => ConfigurationManager.AppSettings["OrgTimeZone"] ?? TimeZoneInfo.Local.Id;

            public string PasswordKey => ConfigurationManager.AppSettings["PasswordKey"];

            public IReadOnlyList<string> OldPasswordKeys => new List<string>();

            public string DataEncryptionKey => ConfigurationManager.AppSettings["DataEncryptionKey"];

            public IReadOnlyList<string> OldDataEncryptionKeys => new List<string>();

            public string RockStoreUrl => ConfigurationManager.AppSettings["RockStoreUrl"];

            public bool IsDuplicateGroupMemberRoleAllowed => bool.TryParse( ConfigurationManager.AppSettings["AllowDuplicateGroupMembers"], out var allowed ) && allowed;

            public bool IsCacheStatisticsEnabled => false;

            public string ObservabilityServiceName => "Bulldozer";

            public string AzureSignalREndpoint => null;

            public string AzureSignalRAccessKey => null;

            public string SparkApiUrl => ConfigurationManager.AppSettings["SparkApiUrl"];

            public string NodeName => Environment.MachineName;

            public string ConnectionString => ConfigurationManager.ConnectionStrings["RockContext"]?.ConnectionString ?? string.Empty;

            public string ReadOnlyConnectionString => ConfigurationManager.ConnectionStrings["RockContextReadOnly"]?.ConnectionString ?? ConnectionString;

            public string AnalyticsConnectionString => ConfigurationManager.ConnectionStrings["RockContextAnalytics"]?.ConnectionString ?? ConnectionString;
        }

        /// <summary>
        /// Rock hosting settings for a desktop process.
        /// </summary>
        private class BulldozerHostingSettings : IHostingSettings
        {
            public BulldozerHostingSettings( string nodeName )
            {
                NodeName = nodeName;
            }

            public DateTime ApplicationStartDateTime { get; } = Rock.RockDateTime.Now;

            public string DotNetVersion => Environment.Version.ToString();

            public string WebRootPath => AppDomain.CurrentDomain.BaseDirectory;

            public string VirtualRootPath => "/";

            public string MachineName => Environment.MachineName;

            public string NodeName { get; }
        }
    }
}
