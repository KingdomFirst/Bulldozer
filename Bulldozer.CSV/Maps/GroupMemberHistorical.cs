// <copyright>
// Copyright 2023 by Kingdom First Solutions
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
using Bulldozer.Model;
using Rock;
using Rock.Data;
using Rock.Model;
using Rock.Web.Cache;
using System;
using System.Collections.Generic;
using System.Data.Entity;
using System.Linq;

namespace Bulldozer.CSV
{
    /// <summary>
    /// Partial of CSVComponent that holds the GroupMemberHistorical import methods
    /// </summary>
    partial class CSVComponent
    {
        /// <summary>
        /// Processes the group member historical list.
        /// </summary>
        private int ImportGroupMemberHistorical()
        {
            this.ReportProgress( 0, $"Preparing {this.GroupMemberHistoricalCsvList.Count} GroupMemberHistorical records for processing..." );
            
            if ( this.GroupDict == null )
            {
                LoadGroupDict();
            }
            if ( this.GroupMemberDict == null )
            {
                LoadGroupMemberDict();
            }
            if ( this.GroupTypeDict == null )
            {
                LoadGroupTypeDict();
            }

            var rockContext = new RockContext();
            var groupMemberService = new GroupMemberService( rockContext );
            var groupMemberLookup = this.GroupMemberDict.ToDictionary( k => k.Key, v => v.Value );
            var groupMemberHistoricalService = new GroupMemberHistoricalService( rockContext );
            var groupMemHistLookup = groupMemberHistoricalService.Queryable()
                                                        .Where( h => !string.IsNullOrEmpty( h.ForeignKey ) && h.ForeignKey.StartsWith( this.ImportInstanceFKPrefix + "^" ) )
                                                        .Select( a => new
                                                        {
                                                            GroupMemberHistorical = a,
                                                            a.ForeignKey
                                                        } )
                                                        .ToDictionary( k => k.ForeignKey, v => v.GroupMemberHistorical );

            // Create GroupMember records for those that do not exist yet. 

            var groupMembersToCreate = this.GroupMemberHistoricalCsvList.OrderBy( gmh => gmh.GroupMemberId )
                                                                        .ThenByDescending( gmh => gmh.ExpireDateTime )
                                                                        .DistinctBy( gmh => new { gmh.GroupMemberId, gmh.GroupId, gmh.PersonId } )
                                                                        .ToList();

            this.ReportProgress( 0, "Creating GroupMember Records" );

            // Slice data into chunks and process
            var workingGroupMemberImportList = groupMembersToCreate.ToList();
            var groupMemberRemainingToProcess = groupMembersToCreate.Count;
            var groupMembersCompleted = 0;

            while ( groupMemberRemainingToProcess > 0 )
            {
                if ( groupMembersCompleted > 0 && groupMembersCompleted % ( this.DefaultChunkSize * 10 ) < 1 )
                {
                    ReportProgress( 0, $"{groupMembersCompleted} GroupMember records processed." );
                }

                if ( groupMembersCompleted % this.DefaultChunkSize < 1 )
                {
                    var csvChunk = workingGroupMemberImportList.Take( Math.Min( this.DefaultChunkSize, workingGroupMemberImportList.Count ) ).ToList();
                    groupMembersCompleted += BulkInsertGroupMembersFromImport( rockContext, csvChunk, groupMemberLookup );
                    groupMemberRemainingToProcess -= csvChunk.Count;
                    workingGroupMemberImportList.RemoveRange( 0, csvChunk.Count );
                    ReportPartialProgress();
                }
            }

            ReportProgress( 0, $"Finished creating GroupMember Records. {groupMembersCompleted} GroupMember records created." );

            LoadGroupMemberDict();
            groupMemberLookup = this.GroupMemberDict.ToDictionary( k => k.Key, v => v.Value );
            
            this.ReportProgress( 0, "Creating GroupMemberHistorical Records" );

            var groupTypeDefaultRoleDict = this.GroupTypeDict.Values.ToDictionary( k => k.Id, v => v.DefaultGroupRole );

            // Slice data into chunks and process
            var workingGroupMemberHistoricalImportList = this.GroupMemberHistoricalCsvList.ToList();
            var groupMemberHistoricalRemainingToProcess = this.GroupMemberHistoricalCsvList.Count;
            var completed = 0;

            while ( groupMemberHistoricalRemainingToProcess > 0 )
            {
                if ( completed > 0 && completed % ( this.DefaultChunkSize * 10 ) < 1 )
                {
                    ReportProgress( 0, $"{completed} GroupMemberHistorical records processed." );
                }

                if ( completed % this.DefaultChunkSize < 1 )
                {
                    var csvChunk = workingGroupMemberHistoricalImportList.Take( Math.Min( this.DefaultChunkSize, workingGroupMemberHistoricalImportList.Count ) ).ToList();
                    completed += BulkGroupMemberHistoricalImport( rockContext, csvChunk, groupMemHistLookup, groupMemberLookup, groupTypeDefaultRoleDict );
                    groupMemberHistoricalRemainingToProcess -= csvChunk.Count;
                    workingGroupMemberHistoricalImportList.RemoveRange( 0, csvChunk.Count );
                    ReportPartialProgress();
                }
            }
            ReportProgress( 0, $"Finished creating GroupMemberHistorical Records. {completed} GroupMemberHistorical records created." );

            return completed;
        }

        /// <summary>
        /// Bulk import of GroupMemberHistoricalImports.
        /// </summary>
        /// <param name="groupMemberHistoricalCsvs">The group imports.</param>
        /// <returns></returns>
        public int BulkInsertGroupMembersFromImport( RockContext rockContext, List<GroupMemberHistoricalCsv> groupMemberHistoricalCsvs, Dictionary<string, GroupMember> groupMemberLookup )
        {
            var groupMemberImports = new List<GroupMemberImport>();
            var groupMemberErrors = string.Empty;
            var groupTypeService = new GroupTypeService( rockContext );

            foreach ( var groupMemberHistoricalCsv in groupMemberHistoricalCsvs )
            {
                var group = this.GroupDict.GetValueOrNull( string.Format( "{0}^{1}", this.ImportInstanceFKPrefix, groupMemberHistoricalCsv.GroupId ) );
                if ( group == null )
                {
                    groupMemberErrors += $"{DateTime.Now}, GroupMember, GroupId {groupMemberHistoricalCsv.GroupId} not found. Group Member record for {groupMemberHistoricalCsv.PersonId} was skipped.\r\n";
                    continue;
                }

                var person = this.PersonDict.GetValueOrNull( string.Format( "{0}^{1}", this.ImportInstanceFKPrefix, groupMemberHistoricalCsv.PersonId ) );
                if ( person == null )
                {
                    groupMemberErrors += $"{DateTime.Now}, GroupMember, PersonId {groupMemberHistoricalCsv.PersonId} not found. Group Member for GroupId {groupMemberHistoricalCsv.GroupId} was skipped.\r\n";
                    continue;
                }

                var newGroupMember = new GroupMemberImport()
                {
                    PersonId = person.Id,
                    GroupId = group.Id,
                    GroupTypeId = group.GroupTypeId,
                    RoleName = groupMemberHistoricalCsv.Role,
                    GroupMemberStatus = groupMemberHistoricalCsv.GroupMemberStatusCurrentEnum.Value,
                    GroupMemberForeignKey = groupMemberHistoricalCsv.GroupMemberId.IsNotNullOrWhiteSpace() ? string.Format( "{0}^{1}", this.ImportInstanceFKPrefix, groupMemberHistoricalCsv.GroupMemberId ) : string.Format( "{0}^{1}_{2}", this.ImportInstanceFKPrefix, groupMemberHistoricalCsv.GroupId, groupMemberHistoricalCsv.PersonId )
                };

                if ( newGroupMember.GroupMemberStatus == GroupMemberStatus.Inactive && groupMemberHistoricalCsv.ExpireDateTime < DateTime.MaxValue )
                {
                    newGroupMember.InactiveDateTime = groupMemberHistoricalCsv.ExpireDateTime;
                }

                if ( !groupMemberHistoricalCsv.IsValidCurrentGroupMemberStatus )
                {
                    groupMemberErrors += $"{DateTime.Now}, GroupMember, Invalid GroupMemberStatusCurrent value ({groupMemberHistoricalCsv.GroupMemberStatusCurrent}) provided for PersonId {groupMemberHistoricalCsv.PersonId}, GroupId {groupMemberHistoricalCsv.GroupId}. GroupMemberStatus was defaulted to \"{groupMemberHistoricalCsv.GroupMemberStatusCurrentEnum.Value}\".\r\n";
                }

                groupMemberImports.Add( newGroupMember );
            }

            var groupMembers = groupMemberImports.Where( v => !groupMemberLookup.ContainsKey( v.GroupMemberForeignKey ) ).ToList();

            // Add GroupType Roles if needed
            BulkInsertGroupTypeRoles( rockContext, groupMembers, groupMemberLookup );

            var importedDateTime = RockDateTime.Now;
            var groupMembersToInsert = new List<GroupMember>();

            var groupMemberImportByGroupType = groupMembers.GroupBy( a => a.GroupTypeId.Value )
                                                .Select( a => new
                                                {
                                                    GroupTypeId = a.Key,
                                                    GroupMembers = a.Select( x => x ).ToList()
                                                } );

            foreach ( var groupMemberImportObj in groupMemberImportByGroupType )
            {
                var groupType = groupTypeService.Get( groupMemberImportObj.GroupTypeId );

                // Query the roles directly: roles for this group type may have just been bulk inserted, and role names match case-insensitively.
                var groupTypeRoleLookup = new GroupTypeRoleService( rockContext ).Queryable().AsNoTracking()
                    .Where( r => r.GroupTypeId == groupMemberImportObj.GroupTypeId )
                    .Select( r => new { r.Id, r.Name } )
                    .ToList()
                    .GroupBy( r => r.Name, StringComparer.OrdinalIgnoreCase )
                    .ToDictionary( k => k.Key, v => v.First().Id, StringComparer.OrdinalIgnoreCase );

                foreach ( var groupMemberImport in groupMemberImportObj.GroupMembers )
                {
                    var groupRoleId = groupMemberImport.RoleName.IsNotNullOrWhiteSpace() ? groupTypeRoleLookup.GetValueOrNull( groupMemberImport.RoleName ) : null;
                    if ( !groupRoleId.HasValue || groupRoleId.Value <= 0 )
                    {
                        groupMemberErrors += $"{DateTime.Now}, GroupMember, Group Role {groupMemberImport.RoleName} not found in Group Type. Group Member for Rock GroupId {groupMemberImport.GroupId}, Rock PersonId {groupMemberImport.PersonId} was set to default group type role.\"Member\".\r\n";
                        groupRoleId = groupType.DefaultGroupRoleId;
                    }
                    groupMembers.FirstOrDefault( gm => gm.GroupMemberForeignKey == groupMemberImport.GroupMemberForeignKey ).RoleId = groupRoleId;
                }

            }
            foreach ( var groupMember in groupMembers )
            {
                var newGroupMember = new GroupMember
                {
                    GroupId = groupMember.GroupId.Value,
                    GroupRoleId = groupMember.RoleId.Value,
                    GroupTypeId = groupMember.GroupTypeId.Value,
                    PersonId = groupMember.PersonId.Value,
                    CreatedDateTime = groupMember.CreatedDate.HasValue ? groupMember.CreatedDate.Value : importedDateTime,
                    ModifiedDateTime = importedDateTime,
                    ForeignKey = groupMember.GroupMemberForeignKey,
                    GroupMemberStatus = groupMember.GroupMemberStatus,
                    InactiveDateTime = groupMember.InactiveDateTime
                };
                groupMembersToInsert.Add( newGroupMember );
            }

            rockContext.BulkInsert( groupMembersToInsert );

            if ( groupMemberErrors.IsNotNullOrWhiteSpace() )
            {
                LogException( null, groupMemberErrors, hasMultipleErrors: true );
            }

            return groupMemberHistoricalCsvs.Count;
        }

        public int BulkGroupMemberHistoricalImport( RockContext rockContext, List<GroupMemberHistoricalCsv> groupMemberHistoricalCsvs, Dictionary<string, GroupMemberHistorical> groupMemHistLookup, Dictionary<string, GroupMember> groupMemberLookup, Dictionary<int, GroupTypeRole> groupTypeDefaultRoleDict )
        {
            var groupMemberHistoricalImports = new List<GroupMemberHistoricalImport>();
            var groupMHErrors = string.Empty;
            var groupTypeRoleLookup = new GroupTypeRoleService( rockContext ).Queryable()
                                                                             .GroupBy( gt => gt.GroupTypeId )
                                                                             .ToDictionary( k => k.Key, v => v.Select( x => x ).ToList() );

            foreach ( var groupMemberHistoricalCsv in groupMemberHistoricalCsvs )
            {
                GroupMember groupMember = null;
                if ( groupMemberHistoricalCsv.GroupMemberId.IsNotNullOrWhiteSpace() )
                {
                    groupMember = groupMemberLookup.GetValueOrNull( $"{this.ImportInstanceFKPrefix}^{groupMemberHistoricalCsv.GroupMemberId}" );
                    if ( groupMember == null && groupMemberHistoricalCsv.PersonId.IsNotNullOrWhiteSpace() && groupMemberHistoricalCsv.GroupId.IsNotNullOrWhiteSpace() )
                    {
                        groupMember = groupMemberLookup.GetValueOrNull( $"{this.ImportInstanceFKPrefix}^{groupMemberHistoricalCsv.GroupId}_{groupMemberHistoricalCsv.PersonId}" );
                    }
                }

                if ( groupMember != null )
                {
                    var newGroupMemberHistorical = new GroupMemberHistoricalImport()
                    {
                        ArchivedDateTime = groupMemberHistoricalCsv.ArchivedDateTime,
                        CurrentRowIndicator = groupMemberHistoricalCsv.CurrentRowIndicator,
                        EffectiveDateTime = groupMemberHistoricalCsv.EffectiveDateTime,
                        ExpireDateTime = groupMemberHistoricalCsv.ExpireDateTime,
                        GroupId = groupMember.GroupId,
                        GroupMember = groupMember,
                        GroupMemberId = groupMember.Id,
                        GroupMemberStatus = groupMemberHistoricalCsv.GroupMemberStatusHistoricalEnum.Value,
                        GroupMemberHistoricalForeignKey = string.Format( "{0}^{1}_{2}_{3}", ImportInstanceFKPrefix, groupMemberHistoricalCsv.GroupId, groupMemberHistoricalCsv.PersonId, long.Parse( groupMemberHistoricalCsv.EffectiveDateTime.ToString( "yyMMddHHmm" ) ) ),
                        GroupTypeId = groupMember.GroupTypeId,
                        PersonId = groupMember.PersonId,
                        InactiveDateTime = groupMemberHistoricalCsv.InactiveDateTime,
                        IsArchived = groupMemberHistoricalCsv.IsArchived,
                        IsLeader = groupMemberHistoricalCsv.IsLeader,
                        Role = groupMemberHistoricalCsv.Role.Left( 100 ),
                    };

                    if ( !groupMemberHistoricalCsv.IsValidHistoricalGroupMemberStatus )
                    {
                        groupMHErrors += $"{DateTime.Now}, GroupMemberHistorical, Invalid GroupMemberStatusHistorical value ({groupMemberHistoricalCsv.GroupMemberStatusHistorical}) provided for PersonId {groupMemberHistoricalCsv.PersonId}, GroupId {groupMemberHistoricalCsv.GroupId}. GroupMemberStatus was defaulted to \"{groupMemberHistoricalCsv.GroupMemberStatusHistoricalEnum.Value}\".\r\n";
                    }
                    groupMemberHistoricalImports.Add( newGroupMemberHistorical );
                }
                else
                {
                    groupMHErrors += $"{DateTime.Now}, GroupMemberHistorical, Invalid Group Member info. Could not find valid GroupMember for GroupMemberId {groupMemberHistoricalCsv.GroupMemberId}, PersonId {groupMemberHistoricalCsv.PersonId}, GroupId {groupMemberHistoricalCsv.GroupId}. GroupMemberHistorical value was skipped.\r\n";
                }
            }

            var groupMemberHistorical = groupMemberHistoricalImports.Where( v => !groupMemHistLookup.ContainsKey( v.GroupMemberHistoricalForeignKey ) ).ToList();

            // Add GroupType Roles if needed

            groupTypeRoleLookup = BulkInsertMemberHistoricalGroupTypeRoles( rockContext, groupMemberHistorical, groupTypeRoleLookup );

            var groupMemberHistoricalToInsert = new List<GroupMemberHistorical>();

            var groupMemHistImportByGroupType = groupMemberHistorical.GroupBy( a => a.GroupTypeId.Value )
                                                .Select( a => new
                                                {
                                                    GroupTypeId = a.Key,
                                                    GroupMemberHistoricals = a.Select( x => x ).ToList()
                                                } );

            // populate GroupMemberHistorical records
            foreach ( var groupMemHistImportObj in groupMemHistImportByGroupType )
            {
                var groupTypeRoleNameLookup = ( groupTypeRoleLookup.GetValueOrNull( groupMemHistImportObj.GroupTypeId ) ?? new List<GroupTypeRole>() )
                    .GroupBy( r => r.Name, StringComparer.OrdinalIgnoreCase )
                    .ToDictionary( k => k.Key, v => v.First(), StringComparer.OrdinalIgnoreCase );

                foreach ( var groupMemHistImport in groupMemHistImportObj.GroupMemberHistoricals )
                {
                    var groupRole = groupMemHistImport.Role.IsNotNullOrWhiteSpace() ? groupTypeRoleNameLookup.GetValueOrNull( groupMemHistImport.Role ) : null;
                    if ( groupRole == null )
                    {
                        groupRole = groupTypeDefaultRoleDict.GetValueOrNull( groupMemHistImportObj.GroupTypeId );
                        if ( groupRole == null )
                        {
                            // The group type was not imported, so its default role is not in the imported group type lookup.
                            var defaultRoleId = GroupTypeCache.Get( groupMemHistImportObj.GroupTypeId )?.DefaultGroupRoleId;
                            groupRole = groupTypeRoleNameLookup.Values.FirstOrDefault( r => r.Id == defaultRoleId ) ?? groupTypeRoleNameLookup.Values.FirstOrDefault();
                        }
                        if ( groupRole == null )
                        {
                            groupMHErrors += $"{DateTime.Now}, GroupMemberHistorical, Group Type {groupMemHistImportObj.GroupTypeId} has no roles. GroupMemberHistorical for Rock GroupId {groupMemHistImport.GroupId}, Rock PersonId {groupMemHistImport.PersonId} was skipped.\r\n";
                            continue;
                        }
                        groupMHErrors += $"{DateTime.Now}, GroupMember, Group Role {groupMemHistImport.Role} not found in Group Type. Group Member for Rock GroupId {groupMemHistImport.GroupId}, Rock PersonId {groupMemHistImport.PersonId} was set to default group type role {groupRole.Name}.\r\n";
                    }

                    var newGroupMemberHistorical = new GroupMemberHistorical
                    {
                        ArchivedDateTime = groupMemHistImport.ArchivedDateTime,
                        CurrentRowIndicator = groupMemHistImport.CurrentRowIndicator,
                        EffectiveDateTime = groupMemHistImport.EffectiveDateTime,
                        ExpireDateTime = groupMemHistImport.ExpireDateTime,
                        GroupId = groupMemHistImport.GroupMember.GroupId,
                        GroupMember = groupMemHistImport.GroupMember,
                        GroupMemberId = groupMemHistImport.GroupMemberId.Value,
                        GroupMemberStatus = groupMemHistImport.GroupMemberStatus,
                        GroupRoleId = groupRole.Id,
                        GroupRoleName = groupRole.Name,
                        InactiveDateTime = groupMemHistImport.InactiveDateTime,
                        IsArchived = groupMemHistImport.IsArchived.GetValueOrDefault(),
                        IsLeader = groupMemHistImport.IsLeader.GetValueOrDefault(),
                        ForeignKey = groupMemHistImport.GroupMemberHistoricalForeignKey
                    };
                    groupMemberHistoricalToInsert.Add( newGroupMemberHistorical );
                }
            }

            rockContext.BulkInsert( groupMemberHistoricalToInsert );

            if ( groupMHErrors.IsNotNullOrWhiteSpace() )
            {
                LogException( null, groupMHErrors, hasMultipleErrors: true );
            }

            return groupMemberHistoricalCsvs.Count;
        }

        /// <summary>
        /// Creates any roles named in the history that its group type does not have yet, and turns on group history for the group types.
        /// </summary>
        /// <returns>The role lookup, reloaded if any roles were created.</returns>
        public Dictionary<int?, List<GroupTypeRole>> BulkInsertMemberHistoricalGroupTypeRoles( RockContext rockContext, List<GroupMemberHistoricalImport> groupMemberHistoricalImports, Dictionary<int?, List<GroupTypeRole>> groupTypeRoleLookup )
        {
            var importedDateTime = RockDateTime.Now;
            var groupMemHistErrors = string.Empty;
            var groupTypeContext = new RockContext();
            var groupTypeService = new GroupTypeService( groupTypeContext );
            bool groupTypeUpdated = false;
            var importedGroupTypeRoleNames = groupMemberHistoricalImports.GroupBy( a => a.GroupTypeId.Value ).Select( a => new
            {
                GroupTypeId = a.Key,
                RoleNames = a.Select( x => x.Role ).Where( r => r.IsNotNullOrWhiteSpace() ).Distinct( StringComparer.OrdinalIgnoreCase ).ToList()
            } );

            // Create any missing roles on the GroupType
            var groupTypeRolesToInsert = new List<GroupTypeRole>();

            foreach ( var importedGroupTypeRoleName in importedGroupTypeRoleNames )
            {
                var groupType = groupTypeService.Get( importedGroupTypeRoleName.GroupTypeId );
                if ( !groupType.EnableGroupHistory )
                {
                    groupType.EnableGroupHistory = true;
                    groupTypeUpdated = true;
                }
                List<GroupTypeRole> existingGroupTypeRoles = groupTypeRoleLookup.GetValueOrNull( importedGroupTypeRoleName.GroupTypeId ) ?? new List<GroupTypeRole>();
                foreach ( var roleName in importedGroupTypeRoleName.RoleNames )
                {
                    if ( !existingGroupTypeRoles.Any( a => a.Name.Left( 100 ).Equals( roleName, StringComparison.OrdinalIgnoreCase ) ) )
                    {
                        var newGroupTypeRole = new GroupTypeRole
                        {
                            GroupTypeId = importedGroupTypeRoleName.GroupTypeId,
                            Name = roleName.Left( 100 ),
                            CreatedDateTime = importedDateTime,
                            ModifiedDateTime = importedDateTime
                        };

                        groupTypeRolesToInsert.Add( newGroupTypeRole );
                    }
                }
            }

            if ( groupTypeUpdated )
            {
                groupTypeContext.SaveChanges();
            }
            
            if ( groupTypeRolesToInsert.Any() )
            {
                rockContext.BulkInsert( groupTypeRolesToInsert );

                // reload lookup to include new roles

                groupTypeRoleLookup = new GroupTypeRoleService( rockContext ).Queryable()
                                                                             .GroupBy( gt => gt.GroupTypeId )
                                                                             .ToDictionary( k => k.Key, v => v.Select( x => x ).ToList() );
            }

            return groupTypeRoleLookup;
        }
    }
}
