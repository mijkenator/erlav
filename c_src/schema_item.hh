#include <stdexcept>
#include <vector>
#include <map>
#include <unordered_map>
#include <string>
#include <string_view>
#include <cstdint>
#include <functional>
#include <algorithm>
#include <numeric>
#include <iostream>
#include <erl_nif.h>
#include "include/json.hpp"

using json = nlohmann::json;

namespace mkh_avro2 {

// Every "name -> position" lookup on a SchemaItem uses NameIndexMap (#27):
// union member type name -> union tag (array_multi_type), non-scalar union
// member name -> childItems position (array_multi_type_child_index), enum
// symbol -> ordinal (also array_multi_type), and record field name ->
// childItems position (field_index_by_name). One container (hashed, O(1))
// and one value type (size_t) instead of a std::map<string,int> here and an
// unordered_map<string,size_t> there; a new name-indexed lookup should reuse
// this rather than add another ad-hoc structure.
//
// std::unordered_map::find(const K&) heterogeneous lookup is C++20
// (P0919/P2077), advertised by __cpp_lib_generic_unordered_lookup. With it,
// encoderecord can probe field_index_by_name straight from the input map's
// key bytes via a std::string_view; without it, every probe has to build a
// temporary std::string, which heap-allocates for names past the SSO
// cutoff (22 bytes on libc++; see #25). c_src/Makefile compiles with
// -std=c++20 only when the toolchain passes a probe for this feature, so
// older compilers keep building (as C++17) with the allocating fallback.
#if defined(__cpp_lib_generic_unordered_lookup) && \
    __cpp_lib_generic_unordered_lookup >= 201811L
#define ERLAV_HETEROGENEOUS_LOOKUP 1
struct StringViewHash {
    using is_transparent = void;
    size_t operator()(std::string_view sv) const noexcept {
        return std::hash<std::string_view>{}(sv);
    }
};
using NameIndexMap =
    std::unordered_map<std::string, size_t, StringViewHash, std::equal_to<>>;
#else
using NameIndexMap = std::unordered_map<std::string, size_t>;
#endif

bool is_scalar(std::string);
int get_scalar_type(std::string);

struct SchemaItem {
    int obj_type = -1;
    int array_type = -1;
    int scalar_type = -1;
    int obj_simple_type = 0;
    int is_nullable = 0;
    // Position of "null" in the union's member list as written in the schema
    // (-1: the union has no null member). "null" is not kept in childItems,
    // so the wire index of a member is its childItems index, plus one if it
    // sits at or after the null (#69). Encoder and decoder both go through
    // union_wire_index() / the same mapping in select_union_branch.
    int null_index = -1;
    // Declared size in bytes for obj_type == 6 (Avro "fixed") -- fixed
    // values have no wire-encoded length prefix (unlike bytes/string),
    // so decode/encode must read/write exactly this many bytes, taken
    // from the schema itself rather than the data (see #39).
    int fixed_size = 0;
    // True for a map SchemaItem (obj_type == 4) whose Avro "values" was a
    // union (JSON array), e.g. {"type": "map", "values": ["null",
    // "string"]}. childItems.size() alone can't distinguish this from a
    // plain "map of one complex type" ({"values": {"type": "record",
    // ...}}) -- both populate childItems identically via
    // read_internal_types -- so this flag is set explicitly at the one
    // point (read_object_type's "map" branches) where the JSON shape of
    // `values` is still known. encodemap/decode_map use it to detect that
    // a per-value union type-index byte must be written/read, instead of
    // taking the "map of plain scalar/complex type" fast path and
    // silently reading/writing the wrong bytes (see #32).
    bool values_are_union = false;
    std::string obj_name;
    std::vector<SchemaItem*> childItems;
    // Names the scalar (or "fixed") type of an array/map/union-member item, or
    // "complex" when the item's type is described by childItems instead.
    // Do NOT compare this to "complex" to find out which: a user type may be
    // named "complex" (or any unresolved bare name may), and then the two are
    // indistinguishable -- that collision crashed the VM (#71). Use
    // has_child_items.
    std::string obj_field = "complex";
    // True when the item type is described by childItems (a record, array, map,
    // enum, fixed or union member), false when it is the scalar named by
    // obj_field. Set wherever obj_field is set to the "complex" marker, so a
    // type that is literally named "complex" never reads as one.
    bool has_child_items = true;
    NameIndexMap array_multi_type;
    std::map<int, std::string> array_multi_type_reverse;
    // For non-scalar union members (array/map/record/enum), maps the
    // member's type name to its position in childItems.
    NameIndexMap array_multi_type_child_index;
    ErlNifEnv* key_env = nullptr; // Only set on root object for cleanup
    std::vector<ERL_NIF_TERM> cached_keys;
    // Maps a record field's name to its position in childItems/cached_keys.
    // Built alongside cached_keys (see init_keys_with_env) so encoderecord
    // can look up "is this input-map key one of my fields, and if so
    // which" in O(1) instead of comparing against every field name in
    // turn -- lets a single pass over the input map's entries replace the
    // previous nfields separate enif_get_map_value scans (each an
    // independent O(map_size) walk of Erlang's flatmap representation).
    NameIndexMap field_index_by_name;

    // Returns the index of the field named by the `len` bytes at `name`, or
    // SIZE_MAX if there is no such field. Allocation-free when
    // ERLAV_HETEROGENEOUS_LOOKUP is set.
    size_t find_field_index(const char* name, size_t len) const {
#ifdef ERLAV_HETEROGENEOUS_LOOKUP
        auto it = field_index_by_name.find(std::string_view(name, len));
#else
        auto it = field_index_by_name.find(std::string(name, len));
#endif
        return it == field_index_by_name.end() ? SIZE_MAX : it->second;
    }

    // Lower bound, in bytes, on this value's encoding on the wire (0 for a
    // value that can be encoded in no bytes at all: null, an empty record,
    // fixed(0), ...). For an array/map SchemaItem, min_item_wire_size is the
    // lower bound for ONE element/entry (a map entry also counts its key).
    // The decoder uses these to reject a block count that the remaining input
    // cannot possibly satisfy (#40): count * min_item_wire_size > bytes left.
    // Only ever an under-estimate, so it can reject nothing that is valid.
    // Filled in once by compute_wire_sizes() at schema-init time (never
    // lazily: a SchemaItem is shared by all schedulers).
    size_t min_wire_size = 0;
    size_t min_item_wire_size = 0;

    static size_t scalar_min_wire_size(int scalar_type) {
        switch (scalar_type) {
            case 2: return 8;  // double
            case 3: return 4;  // float
            case 0: case 1: case 4: case 5: case 6:
                return 1;      // int, long, boolean, string, bytes
            default:
                return 0;      // not a scalar we decode
        }
    }

    void compute_wire_sizes() {
        for (auto* child : childItems) {
            child->compute_wire_sizes();
        }
        switch (obj_type) {
            case 0:
                min_wire_size = scalar_min_wire_size(scalar_type);
                break;
            case 1: // union: the branch index
            case 2: // array: the terminating block
            case 4: // map:   the terminating block
            case 5: // enum:  the symbol index
                min_wire_size = 1;
                break;
            case 3: { // record: its fields, mirroring what decode() skips
                size_t sum = 0;
                for (auto* f : childItems) {
                    if (f->obj_type == 0 && f->scalar_type < 0) continue;
                    if (f->obj_type < 0 || f->obj_type > 6) continue;
                    sum += f->min_wire_size;
                }
                min_wire_size = sum;
                break;
            }
            case 6:
                min_wire_size = fixed_size > 0 ? static_cast<size_t>(fixed_size) : 0;
                break;
            // No default: an unset (-1) or unknown obj_type keeps the initial 0.
        }
        if (obj_type == 2) {
            if (!has_child_items) {
                min_item_wire_size = scalar_min_wire_size(scalar_type);
            } else if (array_type == 1) {
                min_item_wire_size = 1; // union item: the branch index
            } else if (childItems.size() == 1) {
                min_item_wire_size = childItems[0]->min_wire_size;
            } else {
                min_item_wire_size = 0;
            }
        } else if (obj_type == 4) {
            size_t value;
            if (values_are_union) {
                value = 1;
            } else if (!has_child_items) {
                value = scalar_min_wire_size(scalar_type);
            } else if (!childItems.empty()) {
                value = childItems[0]->min_wire_size;
            } else {
                value = 0;
            }
            min_item_wire_size = 1 + value; // key: a string, at least its length byte
        }
    }

    // Same test decode() applies to each record field: a field with no
    // resolvable type consumes no bytes and gets no key.
    bool is_decoded_field() const {
        if (obj_type == 0 && scalar_type < 0) return false;
        if (obj_type < 0 || obj_type > 6) return false;
        return true;
    }

    // enif_make_map_from_arrays sorts the keys of a small map (a flatmap, at
    // most 32 keys) into term order on every call. Record field names are
    // fixed per schema, so decode() writes each key/value straight into its
    // term-order slot and the BEAM's sort gets already-sorted input (#118).
    // Returns, for each name in emission order, its position in term order;
    // empty when there are more than MAP_SMALL_MAP_LIMIT names (a hashmap,
    // where input order does not matter). Binaries compare bytewise, which
    // is what std::string's operator< does.
    static constexpr size_t FLATMAP_MAX_KEYS = 32;
    static std::vector<uint32_t>
    term_order_slots(const std::vector<const std::string*>& names) {
        std::vector<uint32_t> slots;
        if (names.size() > FLATMAP_MAX_KEYS) return slots;
        std::vector<uint32_t> order(names.size());
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
            return *names[a] < *names[b];
        });
        slots.resize(names.size());
        for (uint32_t rank = 0; rank < order.size(); rank++) {
            slots[order[rank]] = rank;
        }
        return slots;
    }

    // For a record: decode_key_slot[k] is the term-order slot of the k-th
    // decoded field (fields failing is_decoded_field() are not counted).
    // Empty for non-records and for records with more than 32 decoded
    // fields. Filled once at schema-init time by compute_decode_key_slots().
    std::vector<uint32_t> decode_key_slot;

    void compute_decode_key_slots() {
        for (auto* child : childItems) {
            child->compute_decode_key_slots();
        }
        if (obj_type != 3) return;
        std::vector<const std::string*> names;
        for (auto* f : childItems) {
            if (f->is_decoded_field()) names.push_back(&f->obj_name);
        }
        decode_key_slot = term_order_slots(names);
    }

    // When true, encodearray/encodemap (mkh_avro2.hh) write the Avro
    // "negative block count" form -- a negative item count followed by the
    // block's encoded byte length, then the items -- instead of the
    // default plain positive count. This is the form erlavro's encoder
    // emits for essentially every array/map (see #15); opted into via
    // erlav_init/2 with the `use_negative_block_count` option, off by
    // default so erlav_init/1 keeps today's byte output unchanged.
    bool use_negative_block_count = false;

    // Set on the root SchemaItem by erlav_init/2 with the
    // `decode_sub_binaries` option (#74). When true, erlav_decode_fast/2
    // returns long strings/bytes as sub-binaries of the input binary instead
    // of copying them. Default off: a sub-binary keeps the WHOLE input alive
    // for as long as any decoded value is held.
    bool decode_sub_binaries = false;

    // Set on the root SchemaItem by erlav_init/2 with the
    // `decode_chunked_strings` option (#117). When true (and
    // decode_sub_binaries is not), erlav_decode_fast/2 copies long
    // strings/bytes into chunk binaries shared within one decode call and
    // returns sub-binaries of those. Default off: a kept string pins its
    // chunk (up to 64 KiB) instead of only its own bytes.
    bool decode_chunked_strings = false;

    // Zero selects the reusable vector; otherwise this is the initial
    // capacity of the request-owned binary output buffer, in bytes.
    size_t encoder_binary_capacity = 0;

    // Propagates the schema-init-time encoding choice to every node in the
    // tree (including union-member children in childItems), so
    // encodearray/encodemap can read si->use_negative_block_count directly
    // regardless of nesting depth.
    void set_negative_block_count(bool v) {
        use_negative_block_count = v;
        for (auto* child : childItems) {
            child->set_negative_block_count(v);
        }
    }

    // Destructor to clean up the shared environment if this is the root object
    ~SchemaItem() {
        if (key_env != nullptr) {
            enif_free_env(key_env);
        }
    }

    // Build binary key terms once in a process-independent env.
    // Called after schema construction; recurses into all children.
    void init_keys() {
        key_env = enif_alloc_env(); // Root object owns the environment
        init_keys_with_env(key_env);
    }

    // Internal recursive function that uses a shared environment
    void init_keys_with_env(ErlNifEnv* shared_env) {
        if (obj_type == 3 && !childItems.empty()) {
            cached_keys.resize(childItems.size());
            field_index_by_name.reserve(childItems.size());
            for (size_t i = 0; i < childItems.size(); i++) {
                const auto& name = childItems[i]->obj_name;
                auto len = name.size();
                unsigned char* data =
                    enif_make_new_binary(shared_env, len, &cached_keys[i]);
                memcpy(data, name.c_str(), len);
                // A duplicate field name would silently collide here,
                // leaving field_index_by_name pointing at only the last
                // occurrence -- encoderecord's single-pass path (see
                // mkh_avro2.hh) would then treat every earlier
                // same-named field as absent from the input map, and for
                // a required non-nullable non-array field that means no
                // bytes get emitted for it at all, corrupting the
                // encoded output. Avro requires field names to be unique
                // within a record, so reject this at schema-init time
                // instead of miscompiling silently at encode time.
                if (!field_index_by_name.emplace(name, i).second) {
                    throw std::runtime_error(
                        "Duplicate field name '" + name + "' in record '" +
                        obj_name + "'");
                }
            }
        }
        for (auto* child : childItems) {
            child->init_keys_with_env(shared_env);
        }
    }

    void set_undefined_obj_type(int ot) {
        if (obj_type == -1) {
            obj_type = ot;
        }
    }

    void set_array_multi_types(json atypes) {
        int index = 0;
        for (auto it : atypes) {
            if (it.is_string()) {
                array_multi_type[it] = index;
                array_multi_type_reverse[index] = it;
            } else if (it.is_object() && it.contains("type") &&
                       it["type"].is_string()) {
                // Non-scalar union member: array, map, record or enum.
                // Keyed by its Avro type keyword, matching the existing
                // "array" convention -- a union is expected to contain at
                // most one member of each such kind.
                std::string ttype = it["type"];
                array_multi_type[ttype] = index;
                array_multi_type_reverse[index] = ttype;
                array_multi_type_child_index[ttype] = childItems.size();
                childItems.push_back(read_object_type(it));
            }
            index++;
        }
    }

    SchemaItem* read_object_type(json otype) {
        SchemaItem* intsi;
        if (otype["type"] == "array") {
            intsi = new SchemaItem("array", otype["items"], 2);
        } else if (otype["type"] == "map") {
            intsi = new SchemaItem("map", otype["values"], 4);
            intsi->values_are_union = otype["values"].is_array();
        } else if (otype["type"] == "record") {
            intsi = new SchemaItem(otype["name"], otype["fields"], 3);
        } else if (otype["type"] == "enum") {
            intsi = new SchemaItem(otype["name"], otype["symbols"], 5);
        } else if (otype["type"] == "fixed") {
            // Inline fixed type given directly as a union member, e.g.
            // ["null", {"type": "fixed", "name": "MD5", "size": 16}] --
            // `otype` here already *is* the fixed type object, unlike the
            // nested "type":{"type":"fixed",...} shape a record field uses
            // (handled in the else-chain below). See #39.
            intsi = new SchemaItem(otype["name"], otype["size"].get<int>());
        } else {
            if (otype["type"].is_string() && is_scalar(otype["type"])) {
                // record field with scalar type
                intsi = new SchemaItem(otype["name"], otype["type"], 0);
            } else if (otype["type"].is_object() &&
                       otype["type"].contains("type") &&
                       otype["type"]["type"] == "array") {
                // array of simple types
                intsi =
                    new SchemaItem(otype["name"], otype["type"]["items"], 2);
            } else if (otype["type"].is_object() &&
                       otype["type"].contains("type") &&
                       otype["type"]["type"] == "map") {
                intsi =
                    new SchemaItem(otype["name"], otype["type"]["values"], 4);
                intsi->values_are_union = otype["type"]["values"].is_array();
            } else if (otype["type"].is_object() &&
                       otype["type"].contains("type") &&
                       otype["type"]["type"] == "record") {
                intsi =
                    new SchemaItem(otype["name"], otype["type"]["fields"], 3);
            } else if (otype["type"].is_object() &&
                       otype["type"].contains("type") &&
                       otype["type"]["type"] == "enum") {
                std::cout << "ENUM"
                          << "\r\n";
                intsi =
                    new SchemaItem(otype["name"], otype["type"]["symbols"], 5);
            } else if (otype["type"].is_object() &&
                       otype["type"].contains("type") &&
                       otype["type"]["type"] == "fixed") {
                // Record field declared as {"name": "f", "type":
                // {"type": "fixed", "name": "MD5", "size": 16}} -- the
                // usual shape for a fixed-typed record field (contrast the
                // inline-union-member shape handled above). See #39.
                intsi = new SchemaItem(
                    otype["name"], otype["type"]["size"].get<int>());
            } else {
                intsi = new SchemaItem(otype["name"], otype["type"]);
            }
        }
        return intsi;
    }

    std::vector<SchemaItem*> read_internal_types(json utypes) {
        std::vector<SchemaItem*> retv;
        SchemaItem* intsi;
        if (utypes.is_array()) {
            int member_position = 0; // index in the schema's member list, null included
            for (auto it : utypes) {
                if (it.is_string() && "null" == it) {
                    is_nullable = 1;
                    null_index = member_position;
                } else if (it.is_string()) {
                    obj_field = it;
                    has_child_items = false;
                    // Keep scalar_type in lockstep with obj_field so callers
                    // can trust si->scalar_type directly instead of calling
                    // get_scalar_type(si->obj_field) (a linear scan) every
                    // encode. -1 for non-scalar obj_field values (e.g.
                    // "array"), matching get_scalar_type's "not found".
                    scalar_type = get_scalar_type(it);
                    intsi = new SchemaItem("union_member", it, 0);
                    retv.push_back(intsi);
                } else if (it.is_object()) {
                    retv.push_back(read_object_type(it));
                } else {
                    throw std::runtime_error("Not implemented 5");
                }
                member_position++;
            }
        } else if (utypes.is_object()) {
            retv.push_back(read_object_type(utypes));
        } else {
            throw std::runtime_error("Not implemented 7");
        }
        return retv;
    }

    // Wire index of the union member childItems[child], i.e. its position in
    // the schema's member list. "null" is not stored in childItems, so every
    // member at or after the null's position is one further along (#69).
    int union_wire_index(size_t child) const {
        return static_cast<int>(child) +
               ((null_index >= 0 && static_cast<int>(child) >= null_index) ? 1 : 0);
    }

    // Inverse of union_wire_index() for a non-null wire index: the childItems
    // index it selects. The caller has already dealt with the null index.
    size_t union_child_index(uint32_t wire) const {
        return (null_index >= 0 && static_cast<int>(wire) > null_index) ? wire - 1 : wire;
    }

    // Number of members as the wire sees them: the non-null ones plus null.
    size_t union_member_count() const {
        return childItems.size() + (is_nullable ? 1 : 0);
    }

    SchemaItem(std::string name, json jtypes, int ot) {
        obj_name = name;
        obj_type = ot;
        if (jtypes.is_string()) {
            // scalar types -- or a bare type name that was never resolved to a
            // definition (a self-reference past the first level, an unknown
            // name). Either way the item is named, not described by
            // childItems, even if the name is the marker string "complex"
            // (#71): has_child_items says which.
            set_undefined_obj_type(0);
            obj_field = jtypes;
            has_child_items = false;
            array_type = 0;
            scalar_type = get_scalar_type(jtypes);
        } else if ((2 == ot) && (jtypes.is_array())) {
            // array of multiple types
            array_type = 1;
            set_undefined_obj_type(0);
            obj_field = "complex";
            has_child_items = true;
            set_array_multi_types(jtypes);
            scalar_type = -1;
        } else if ((5 == ot) && (jtypes.is_array())) { // enum
            set_array_multi_types(
                jtypes); // enum use array_multi_type to store possible values
            obj_field = "complex";
            has_child_items = true;
            scalar_type = -1;
        } else {
            array_type = 0;
            childItems = read_internal_types(jtypes);
        }
    }
    SchemaItem(std::string name, json jtypes) {
        obj_name = name;
        if (jtypes.is_string()) {
            // scalar types (and the bare names "map"/"array"/"record")
            set_undefined_obj_type(0);
            obj_field = jtypes;
            has_child_items = false;
            if ("map" == jtypes) {
                obj_type = 4;
            } else if ("array" == jtypes) {
                obj_type = 2;
            } else if ("record" == jtypes) {
                obj_type = 3;
            }
        } else if (jtypes.is_array()) { // union type
            obj_type = 1;
            childItems = read_internal_types(jtypes);
        } else {
            childItems = read_internal_types(jtypes);
        }
    }

    // Avro "fixed" type -- a fixed-size binary value with no wire-encoded
    // length prefix (unlike bytes/string, whose length is read from the
    // data itself). obj_type 6 is dedicated to it: it isn't a scalar in
    // the existing 0-5 numbering (scalar_type stays -1, matching the
    // "not a scalar" convention used by array/map/record/enum) and isn't
    // a union/array/record/map/enum either. See #39.
    SchemaItem(std::string name, int size) {
        obj_name = name;
        obj_type = 6;
        fixed_size = size;
        obj_field = "fixed";
        has_child_items = false;
        scalar_type = -1;
    }
};

}
