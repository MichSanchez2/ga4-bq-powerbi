import React, { useState } from 'react';
import {
  Modal,
  View,
  Text,
  TextInput,
  TouchableOpacity,
  StyleSheet,
  ScrollView,
  Alert,
} from 'react-native';
import { Ionicons } from '@expo/vector-icons';
import { SafeAreaView } from 'react-native-safe-area-context';
import { useTheme } from '@/hooks/useTheme';
import { Button } from '@/components/ui/Button';
import type { CalendarEvent } from '@/types';
import { HABIT_COLORS } from '@/constants/Colors';

interface EventModalProps {
  visible: boolean;
  event?: CalendarEvent;
  initialDate?: string;
  onClose: () => void;
  onSave: (data: Omit<CalendarEvent, 'id'>) => void;
  onDelete?: (id: string) => void;
  hasConflict?: (start: string, end: string, excludeId?: string) => boolean;
}

const toTimeStr = (iso: string) => {
  const d = new Date(iso);
  return `${d.getHours().toString().padStart(2, '0')}:${d.getMinutes().toString().padStart(2, '0')}`;
};

const buildISO = (date: string, time: string) => {
  return new Date(`${date}T${time}:00`).toISOString();
};

export const EventModal = ({
  visible,
  event,
  initialDate,
  onClose,
  onSave,
  onDelete,
  hasConflict,
}: EventModalProps) => {
  const { colors } = useTheme();
  const today = new Date().toISOString().split('T')[0];

  const [title, setTitle] = useState(event?.title ?? '');
  const [description, setDescription] = useState(event?.description ?? '');
  const [location, setLocation] = useState(event?.location ?? '');
  const [date, setDate] = useState(
    event ? event.startDate.split('T')[0] : (initialDate ?? today)
  );
  const [startTime, setStartTime] = useState(event ? toTimeStr(event.startDate) : '09:00');
  const [endTime, setEndTime] = useState(event ? toTimeStr(event.endDate) : '10:00');
  const [color, setColor] = useState(event?.color ?? HABIT_COLORS[0]);

  const handleSave = () => {
    if (!title.trim()) {
      Alert.alert('Título requerido', 'Por favor ingresa un título para el evento.');
      return;
    }
    const startISO = buildISO(date, startTime);
    const endISO = buildISO(date, endTime);
    if (endISO <= startISO) {
      Alert.alert('Horario inválido', 'La hora de fin debe ser posterior al inicio.');
      return;
    }
    if (hasConflict?.(startISO, endISO, event?.id)) {
      Alert.alert(
        'Conflicto detectado',
        'Este evento se superpone con otro. ¿Deseas guardarlo de todas formas?',
        [
          { text: 'Cancelar', style: 'cancel' },
          { text: 'Guardar igual', onPress: () => save(startISO, endISO) },
        ]
      );
      return;
    }
    save(startISO, endISO);
  };

  const save = (startISO: string, endISO: string) => {
    onSave({ title: title.trim(), description, location, startDate: startISO, endDate: endISO, color });
    onClose();
  };

  const handleDelete = () => {
    if (!event || !onDelete) return;
    Alert.alert('Eliminar evento', '¿Seguro que quieres eliminar este evento?', [
      { text: 'Cancelar', style: 'cancel' },
      { text: 'Eliminar', style: 'destructive', onPress: () => { onDelete(event.id); onClose(); } },
    ]);
  };

  return (
    <Modal visible={visible} animationType="slide" presentationStyle="pageSheet">
      <SafeAreaView style={[styles.safe, { backgroundColor: colors.background }]} edges={['top', 'bottom']}>
        <View style={[styles.header, { borderBottomColor: colors.border }]}>
          <TouchableOpacity onPress={onClose}>
            <Text style={[styles.cancel, { color: colors.primary }]}>Cancelar</Text>
          </TouchableOpacity>
          <Text style={[styles.headerTitle, { color: colors.text }]}>
            {event ? 'Editar evento' : 'Nuevo evento'}
          </Text>
          <TouchableOpacity onPress={handleSave}>
            <Text style={[styles.save, { color: colors.primary }]}>Guardar</Text>
          </TouchableOpacity>
        </View>

        <ScrollView contentContainerStyle={styles.content}>
          <TextInput
            placeholder="Título del evento"
            placeholderTextColor={colors.textTertiary}
            value={title}
            onChangeText={setTitle}
            style={[styles.titleInput, { color: colors.text, borderBottomColor: colors.border }]}
          />

          <View style={[styles.field, { borderBottomColor: colors.border }]}>
            <Ionicons name="calendar-outline" size={18} color={colors.textSecondary} />
            <TextInput
              placeholder="YYYY-MM-DD"
              placeholderTextColor={colors.textTertiary}
              value={date}
              onChangeText={setDate}
              style={[styles.fieldInput, { color: colors.text }]}
            />
          </View>

          <View style={[styles.timeRow, { borderBottomColor: colors.border }]}>
            <Ionicons name="time-outline" size={18} color={colors.textSecondary} />
            <TextInput
              placeholder="09:00"
              placeholderTextColor={colors.textTertiary}
              value={startTime}
              onChangeText={setStartTime}
              style={[styles.timeInput, { color: colors.text }]}
            />
            <Text style={[styles.timeSep, { color: colors.textSecondary }]}>→</Text>
            <TextInput
              placeholder="10:00"
              placeholderTextColor={colors.textTertiary}
              value={endTime}
              onChangeText={setEndTime}
              style={[styles.timeInput, { color: colors.text }]}
            />
          </View>

          <View style={[styles.field, { borderBottomColor: colors.border }]}>
            <Ionicons name="location-outline" size={18} color={colors.textSecondary} />
            <TextInput
              placeholder="Ubicación (opcional)"
              placeholderTextColor={colors.textTertiary}
              value={location}
              onChangeText={setLocation}
              style={[styles.fieldInput, { color: colors.text }]}
            />
          </View>

          <View style={[styles.field, { borderBottomColor: colors.border }]}>
            <Ionicons name="document-text-outline" size={18} color={colors.textSecondary} />
            <TextInput
              placeholder="Descripción (opcional)"
              placeholderTextColor={colors.textTertiary}
              value={description}
              onChangeText={setDescription}
              multiline
              style={[styles.fieldInput, { color: colors.text }]}
            />
          </View>

          <View style={styles.colorSection}>
            <Text style={[styles.colorLabel, { color: colors.textSecondary }]}>Color</Text>
            <View style={styles.colorRow}>
              {HABIT_COLORS.map((c) => (
                <TouchableOpacity
                  key={c}
                  onPress={() => setColor(c)}
                  style={[styles.colorDot, { backgroundColor: c, borderWidth: color === c ? 3 : 0, borderColor: '#fff' }]}
                />
              ))}
            </View>
          </View>

          {event && onDelete && (
            <TouchableOpacity onPress={handleDelete} style={styles.deleteBtn}>
              <Text style={[styles.deleteText, { color: colors.error }]}>Eliminar evento</Text>
            </TouchableOpacity>
          )}
        </ScrollView>
      </SafeAreaView>
    </Modal>
  );
};

const styles = StyleSheet.create({
  safe: { flex: 1 },
  header: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'center',
    paddingHorizontal: 20,
    paddingVertical: 14,
    borderBottomWidth: 1,
  },
  headerTitle: { fontSize: 16, fontWeight: '600' },
  cancel: { fontSize: 16 },
  save: { fontSize: 16, fontWeight: '600' },
  content: { padding: 20, gap: 0 },
  titleInput: {
    fontSize: 22,
    fontWeight: '600',
    paddingVertical: 16,
    borderBottomWidth: 1,
    marginBottom: 0,
  },
  field: {
    flexDirection: 'row',
    alignItems: 'flex-start',
    gap: 12,
    paddingVertical: 14,
    borderBottomWidth: 1,
  },
  fieldInput: { flex: 1, fontSize: 15 },
  timeRow: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 12,
    paddingVertical: 14,
    borderBottomWidth: 1,
  },
  timeInput: { width: 60, fontSize: 15, textAlign: 'center' },
  timeSep: { fontSize: 16 },
  colorSection: { paddingTop: 20 },
  colorLabel: { fontSize: 12, fontWeight: '600', letterSpacing: 0.6, textTransform: 'uppercase', marginBottom: 12 },
  colorRow: { flexDirection: 'row', gap: 12 },
  colorDot: { width: 30, height: 30, borderRadius: 15 },
  deleteBtn: { marginTop: 32, alignItems: 'center', paddingVertical: 14 },
  deleteText: { fontSize: 16, fontWeight: '500' },
});
