#!/usr/bin/env bash
set -Eeuo pipefail

unset LD_LIBRARY_PATH

args=("$@")
temporary_files=()

cleanup() {
    if [[ ${#temporary_files[@]} -gt 0 ]]; then
        rm -f "${temporary_files[@]}"
    fi
}
trap cleanup EXIT

for index in "${!args[@]}"; do
    source_path="${args[index]}"
    if [[ ! -f "${source_path}" ]]; then
        continue
    fi

    case "$(basename "${source_path}")" in
        postgresql.conf.user|postgresql.conf.user_*)
            if grep -Eq '^[[:space:]]*(set_global_snapshot|use_local_sequence)[[:space:]]*=' "${source_path}"; then
                temporary_file="$(mktemp)"
                sed -E \
                    -e 's/^[[:space:]]*set_global_snapshot[[:space:]]*=.*$/is_centralized_mode = on/' \
                    -e '/^[[:space:]]*use_local_sequence[[:space:]]*=/d' \
                    "${source_path}" > "${temporary_file}"
                chmod 0644 "${temporary_file}"
                args[index]="${temporary_file}"
                temporary_files+=("${temporary_file}")
                printf '[OpenTenBase] Adapted v5.0 centralized GUCs for opentenbase_ctl\n' >&2
            fi
            ;;
    esac
done

/usr/bin/scp "${args[@]}"
