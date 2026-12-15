// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cmd

import (
	"fmt"

	"github.com/spf13/cobra"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/kubectl-ate/internal/printer"
	"google.golang.org/protobuf/encoding/protojson"
)

var (
	getExternalVolumeAtespaceFlag     string
	getExternalVolumeAllAtespacesFlag bool
	importExternalVolumeFilenameFlag  string
	deleteExternalVolumeAtespaceFlag  string
)

var importExternalVolumeCmd = &cobra.Command{
	Use:     "external-volume -f <manifest>",
	Aliases: []string{"external-volumes", "externalvolume", "externalvolumes"},
	Short:   "Import an existing storage volume as an unmanaged external volume",
	Long:    `Import an existing storage volume from a single YAML or JSON manifest holding one ateapi.ImportExternalVolumeRequest message in protojson form. Substrate never provisions or deletes the storage of an imported volume.`,
	Args:    noArgs("", "filename"),
	RunE: func(cmd *cobra.Command, _ []string) error {
		data, err := readFileOrStdin(cmd.InOrStdin(), importExternalVolumeFilenameFlag)
		if err != nil {
			return err
		}
		jsonData, err := manifestToJSON(data)
		if err != nil {
			return fmt.Errorf("failed to parse external volume manifest %q: %w", importExternalVolumeFilenameFlag, err)
		}
		req := &ateapi.ImportExternalVolumeRequest{}
		if err := protojson.Unmarshal(jsonData, req); err != nil {
			return fmt.Errorf("failed to parse external volume manifest %q: invalid ImportExternalVolumeRequest: %w", importExternalVolumeFilenameFlag, err)
		}
		client, err := newAPIClient(cmd)
		if err != nil {
			return fmt.Errorf("failed to connect to ate-api-server: %w", err)
		}
		defer client.Close()
		volume, err := client.ImportExternalVolume(cmd.Context(), req)
		if err != nil {
			return fmt.Errorf("failed to import external volume: %w", err)
		}
		return printer.PrintExternalVolumeTo(cmd.OutOrStdout(), volume, outputFmt)
	},
}

var deleteExternalVolumeCmd = &cobra.Command{
	Use:     "external-volume <volume-name>",
	Aliases: []string{"external-volumes", "externalvolume", "externalvolumes"},
	Short:   "Delete an external volume that no actor references",
	Long:    `Delete an external volume that no actor references. The storage of a managed volume is deleted with it. The storage of an imported volume is left alone.`,
	Args:    exactlyOneArg("<volume-name>", "atespace"),
	RunE: func(cmd *cobra.Command, args []string) error {
		client, err := newAPIClient(cmd)
		if err != nil {
			return fmt.Errorf("failed to connect to ate-api-server: %w", err)
		}
		defer client.Close()
		if _, err := client.DeleteExternalVolume(cmd.Context(), &ateapi.DeleteExternalVolumeRequest{
			ExternalVolume: &ateapi.ObjectRef{Atespace: deleteExternalVolumeAtespaceFlag, Name: args[0]},
		}); err != nil {
			return fmt.Errorf("failed to delete external volume %q: %w", args[0], err)
		}
		fmt.Fprintf(cmd.OutOrStdout(), "external volume %q deleted\n", args[0])
		return nil
	},
}

var getExternalVolumesCmd = &cobra.Command{
	Use:     "external-volume [volume-name ...]",
	Aliases: []string{"external-volumes", "externalvolume", "externalvolumes"},
	Short:   "List or get external volumes",
	Args:    cobra.ArbitraryArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		if err := validateAtespaceFlags("external volumes", args, getExternalVolumeAtespaceFlag, getExternalVolumeAllAtespacesFlag); err != nil {
			return err
		}

		ctx := cmd.Context()
		client, err := newAPIClient(cmd)
		if err != nil {
			return fmt.Errorf("failed to connect to ate-api-server: %w", err)
		}
		defer client.Close()

		if len(args) > 0 {
			volumes := make([]*ateapi.ExternalVolume, 0, len(args))
			for _, name := range args {
				volume, err := client.GetExternalVolume(ctx, &ateapi.GetExternalVolumeRequest{
					ExternalVolume: &ateapi.ObjectRef{Atespace: getExternalVolumeAtespaceFlag, Name: name},
				})
				if err != nil {
					return fmt.Errorf("failed to get external volume %q: %w", name, err)
				}
				volumes = append(volumes, volume)
			}
			if len(volumes) == 1 {
				return printer.PrintExternalVolumeTo(cmd.OutOrStdout(), volumes[0], outputFmt)
			}
			return printer.PrintExternalVolumesTo(cmd.OutOrStdout(), volumes, outputFmt)
		}

		var volumes []*ateapi.ExternalVolume
		pageToken := ""
		for {
			resp, err := client.ListExternalVolumes(ctx, &ateapi.ListExternalVolumesRequest{
				Atespace: getExternalVolumeAtespaceFlag,
				Options:  &ateapi.ListOptions{PageSize: 1000, PageToken: pageToken},
			})
			if err != nil {
				return fmt.Errorf("failed to list external volumes: %w", err)
			}
			volumes = append(volumes, resp.GetExternalVolumes()...)
			pageToken = resp.GetNextPageToken()
			if pageToken == "" {
				break
			}
		}
		return printer.PrintExternalVolumesTo(cmd.OutOrStdout(), volumes, outputFmt)
	},
}

func init() {
	getExternalVolumesCmd.Flags().StringVarP(&getExternalVolumeAtespaceFlag, "atespace", "a", "", "get external volumes in a specific atespace (mutually exclusive with --all-atespaces)")
	getExternalVolumesCmd.Flags().BoolVarP(&getExternalVolumeAllAtespacesFlag, "all-atespaces", "A", false, "get external volumes across all atespaces (mutually exclusive with --atespace)")
	getCmd.AddCommand(getExternalVolumesCmd)
	importExternalVolumeCmd.Flags().StringVarP(&importExternalVolumeFilenameFlag, "filename", "f", "", "manifest file holding a single JSON or YAML ImportExternalVolumeRequest document, or - for stdin")
	importCmd.AddCommand(importExternalVolumeCmd)
	deleteExternalVolumeCmd.Flags().StringVarP(&deleteExternalVolumeAtespaceFlag, "atespace", "a", "", "atespace of the external volume")
	deleteCmd.AddCommand(deleteExternalVolumeCmd)
}
