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
import type { Task, Priority } from '@/types';

interface TaskModalProps {
  visible: boolean;
  task?: Task;
  onClose: () => void;
  onSave: (data: Omit<Task, 'id' | 'createdAt' | 'subtasks'>) => void;
  onDelete?: (id: string) => void;
}

const PRIORITIES: { value: Priority; label: string; color: string }[] = [
  { value: 'high', label: 'Alta', color: '#F43F5E' },
  { value: 'medium', label: 'Media', color: '#F59E0B' },
  { value: 'low', label: 'Baja', color: '#10B981' },
];

export const TaskModal = ({ visible, task, onClose, onSave, onDelete }: TaskModalProps) => {
  const { colors } = useTheme();
  const [title, setTitle] = useState(task?.title ?? '');
  const [description, setDescription] = useState(task?.description ?? '');
  const [priority, setPriority] = useState<Priority>(task?.priority ?? 'medium');
  const [dueDate, setDueDate] = useState(task?.dueDate ?? '');

  const handleSave = () => {
    if (!title.trim()) {
      Alert.alert('Título requerido', 'Por favor escribe un título para la tarea.');
      return;
    }
    onSave({
      title: title.trim(),
      description: description.trim(),
      priority,
      status: task?.status ?? 'pending',
      dueDate: dueDate || undefined,
      tags: task?.tags,
    });
    onClose();
  };

  const handleDelete = () => {
    if (!task || !onDelete) return;
    Alert.alert('Eliminar tarea', '¿Seguro que quieres eliminar esta tarea?', [
      { text: 'Cancelar', style: 'cancel' },
      { text: 'Eliminar', style: 'destructive', onPress: () => { onDelete(task.id); onClose(); } },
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
            {task ? 'Editar tarea' : 'Nueva tarea'}
          </Text>
          <TouchableOpacity onPress={handleSave}>
            <Text style={[styles.save, { color: colors.primary }]}>Guardar</Text>
          </TouchableOpacity>
        </View>

        <ScrollView contentContainerStyle={styles.content}>
          <TextInput
            placeholder="¿Qué necesitas hacer?"
            placeholderTextColor={colors.textTertiary}
            value={title}
            onChangeText={setTitle}
            style={[styles.titleInput, { color: colors.text, borderBottomColor: colors.border }]}
            autoFocus
          />

          <TextInput
            placeholder="Descripción (opcional)"
            placeholderTextColor={colors.textTertiary}
            value={description}
            onChangeText={setDescription}
            multiline
            style={[styles.descInput, { color: colors.text, borderBottomColor: colors.border }]}
          />

          <View style={styles.section}>
            <Text style={[styles.sectionLabel, { color: colors.textSecondary }]}>Prioridad</Text>
            <View style={styles.priorityRow}>
              {PRIORITIES.map((p) => (
                <TouchableOpacity
                  key={p.value}
                  onPress={() => setPriority(p.value)}
                  style={[
                    styles.priorityChip,
                    {
                      backgroundColor: priority === p.value ? `${p.color}20` : colors.borderSubtle,
                      borderColor: priority === p.value ? p.color : colors.border,
                    },
                  ]}
                >
                  <View style={[styles.priorityDot, { backgroundColor: p.color }]} />
                  <Text style={[styles.priorityLabel, { color: priority === p.value ? p.color : colors.textSecondary }]}>
                    {p.label}
                  </Text>
                </TouchableOpacity>
              ))}
            </View>
          </View>

          <View style={styles.section}>
            <Text style={[styles.sectionLabel, { color: colors.textSecondary }]}>Fecha límite</Text>
            <View style={[styles.dateField, { backgroundColor: colors.borderSubtle, borderColor: colors.border }]}>
              <Ionicons name="calendar-outline" size={16} color={colors.textSecondary} />
              <TextInput
                placeholder="YYYY-MM-DD"
                placeholderTextColor={colors.textTertiary}
                value={dueDate}
                onChangeText={setDueDate}
                style={[styles.dateInput, { color: colors.text }]}
              />
              {dueDate ? (
                <TouchableOpacity onPress={() => setDueDate('')}>
                  <Ionicons name="close-circle" size={16} color={colors.textTertiary} />
                </TouchableOpacity>
              ) : null}
            </View>
          </View>

          {task && onDelete && (
            <TouchableOpacity onPress={handleDelete} style={styles.deleteBtn}>
              <Text style={[styles.deleteText, { color: colors.error }]}>Eliminar tarea</Text>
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
  content: { padding: 20, gap: 4 },
  titleInput: {
    fontSize: 20,
    fontWeight: '600',
    paddingVertical: 14,
    borderBottomWidth: 1,
  },
  descInput: {
    fontSize: 15,
    paddingVertical: 14,
    borderBottomWidth: 1,
    minHeight: 80,
    textAlignVertical: 'top',
  },
  section: { paddingTop: 20, gap: 10 },
  sectionLabel: { fontSize: 11, fontWeight: '600', letterSpacing: 0.6, textTransform: 'uppercase' },
  priorityRow: { flexDirection: 'row', gap: 8 },
  priorityChip: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 6,
    paddingHorizontal: 14,
    paddingVertical: 8,
    borderRadius: 10,
    borderWidth: 1.5,
  },
  priorityDot: { width: 8, height: 8, borderRadius: 4 },
  priorityLabel: { fontSize: 13, fontWeight: '600' },
  dateField: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 10,
    paddingHorizontal: 14,
    paddingVertical: 12,
    borderRadius: 12,
    borderWidth: 1,
  },
  dateInput: { flex: 1, fontSize: 15 },
  deleteBtn: { marginTop: 32, alignItems: 'center', paddingVertical: 14 },
  deleteText: { fontSize: 16, fontWeight: '500' },
});
